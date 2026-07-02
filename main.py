"""
JB Running Club — Backend de Asistencia
FastAPI + PostgreSQL + Google Sheets
"""

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from pydantic import BaseModel
from typing import Optional
from datetime import datetime, date
import asyncpg
import httpx
import asyncio
import io
import csv
import os

# ─── CONFIG ───────────────────────────────────────
SHEETS_ID  = os.getenv("SHEETS_ID", "1FrxrLdYoatd3KArp9vbkqOQOPVMCb91My5DJUVGTP-c")
SHEETS_URL = f"https://docs.google.com/spreadsheets/d/{SHEETS_ID}/gviz/tq?tqx=out:csv&sheet=Sheet1"
DATABASE_URL = os.getenv("DATABASE_URL", "")

SEDES = [
    "Parque Sarmiento",
    "Kempes Turno Mañana",
    "Kempes Turno Tarde",
    "Manantiales",
    "Villa Allende",
]

# ─── APP ──────────────────────────────────────────
app = FastAPI(title="JB Running Club", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# ─── CACHE EN MEMORIA ─────────────────────────────
alumnos_cache: dict = {}   # { dni: {apellido, nombre, telefono, estado} }
cache_timestamp: Optional[datetime] = None

# ─── DB POOL ──────────────────────────────────────
db_pool: Optional[asyncpg.Pool] = None

async def get_db():
    return await db_pool.acquire()

# ─── STARTUP ──────────────────────────────────────
@app.on_event("startup")
async def startup():
    global db_pool
    db_pool = await asyncpg.create_pool(DATABASE_URL, min_size=2, max_size=10)
    await init_db()
    await sync_sheets()

async def init_db():
    async with db_pool.acquire() as conn:
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS asistencias (
                id          SERIAL PRIMARY KEY,
                dni         VARCHAR(20) NOT NULL,
                nombre      VARCHAR(200) NOT NULL,
                apellido    VARCHAR(200) NOT NULL DEFAULT '',
                telefono    VARCHAR(50)  DEFAULT '',
                fecha       DATE NOT NULL,
                hora        TIME NOT NULL,
                sede        VARCHAR(100) NOT NULL,
                tipo        VARCHAR(50)  NOT NULL DEFAULT 'activo',
                metodo      VARCHAR(50)  NOT NULL DEFAULT 'alumno',
                created_at  TIMESTAMP DEFAULT NOW()
            );
            CREATE UNIQUE INDEX IF NOT EXISTS idx_asistencia_unica
                ON asistencias(dni, fecha, sede);
            CREATE INDEX IF NOT EXISTS idx_dni ON asistencias(dni);
            CREATE INDEX IF NOT EXISTS idx_fecha ON asistencias(fecha);
            CREATE INDEX IF NOT EXISTS idx_sede ON asistencias(sede);

            CREATE TABLE IF NOT EXISTS alumnos_nuevos (
                id         SERIAL PRIMARY KEY,
                dni        VARCHAR(20) UNIQUE NOT NULL,
                nombre     VARCHAR(200) NOT NULL,
                apellido   VARCHAR(200) NOT NULL DEFAULT '',
                telefono   VARCHAR(50)  DEFAULT '',
                email      VARCHAR(200) DEFAULT '',
                obs        TEXT         DEFAULT '',
                created_at TIMESTAMP DEFAULT NOW()
            );
        """)

# ─── SYNC GOOGLE SHEETS ───────────────────────────
async def sync_sheets():
    global alumnos_cache, cache_timestamp
    try:
        async with httpx.AsyncClient(timeout=15) as client:
            resp = await client.get(SHEETS_URL)
            resp.raise_for_status()
        lines = resp.text.strip().split("\n")
        nueva_cache = {}
        for line in lines[1:]:   # skip header
            cols = next(csv.reader([line]))
            if len(cols) < 5:
                continue
            dni, apellido, nombre, telefono, estado = (c.strip().strip('"') for c in cols[:5])
            if dni:
                nueva_cache[dni] = {
                    "dni": dni,
                    "apellido": apellido,
                    "nombre": nombre,
                    "telefono": telefono,
                    "estado": estado,
                }
        alumnos_cache = nueva_cache
        cache_timestamp = datetime.now()
        return len(alumnos_cache)
    except Exception as e:
        print(f"Error sync sheets: {e}")
        return 0

# ─── SCHEMAS ──────────────────────────────────────
class RegistroAsistencia(BaseModel):
    dni:    str
    sede:   str
    metodo: Optional[str] = "alumno"

class AlumnoNuevo(BaseModel):
    dni:      str
    nombre:   str
    apellido: str
    telefono: Optional[str] = ""
    email:    Optional[str] = ""
    obs:      Optional[str] = ""
    sede:     str
    metodo:   Optional[str] = "entrenador"

# ─── HELPERS ──────────────────────────────────────
def get_argentina_datetime():
    from datetime import timezone, timedelta
    tz_arg = timezone(timedelta(hours=-3))
    now = datetime.now(tz_arg)
    return now.date(), now.time().replace(microsecond=0)

def validar_dni(dni: str) -> bool:
    d = dni.strip().replace(".", "").replace("-", "")
    return d.isdigit() and 6 <= len(d) <= 8

def normalizar_dni(dni: str) -> str:
    return dni.strip().replace(".", "").replace("-", "").replace(" ", "")

# ══════════════════════════════════════════════════
#  ENDPOINTS
# ══════════════════════════════════════════════════

# ─── HEALTH ───────────────────────────────────────
@app.get("/")
async def health():
    return {
        "status": "ok",
        "alumnos_en_cache": len(alumnos_cache),
        "cache_actualizado": cache_timestamp.isoformat() if cache_timestamp else None,
    }

# ─── SEDES ────────────────────────────────────────
@app.get("/sedes")
async def get_sedes():
    return {"sedes": SEDES}

# ─── SYNC MANUAL ──────────────────────────────────
@app.post("/sync")
async def sync_manual():
    n = await sync_sheets()
    return {"ok": True, "alumnos_sincronizados": n, "timestamp": datetime.now().isoformat()}

# ─── BUSCAR ALUMNO POR DNI ────────────────────────
@app.get("/alumno/{dni}")
async def buscar_alumno(dni: str):
    dni = normalizar_dni(dni)
    if not validar_dni(dni):
        raise HTTPException(400, "DNI inválido")

    # 1. Buscar en cache (alumnos activos de Sheets)
    if dni in alumnos_cache:
        a = alumnos_cache[dni]
        return {
            "encontrado": True,
            "tipo": "activo" if a["estado"].lower() == "activo" else "inactivo",
            "alumno": a,
        }

    # 2. Buscar en alumnos nuevos registrados
    async with db_pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT * FROM alumnos_nuevos WHERE dni=$1", dni
        )
    if row:
        return {
            "encontrado": True,
            "tipo": "nuevo",
            "alumno": {
                "dni": row["dni"],
                "nombre": row["nombre"],
                "apellido": row["apellido"],
                "telefono": row["telefono"],
                "estado": "nuevo",
            },
        }

    return {"encontrado": False, "tipo": "desconocido", "alumno": None}

# ─── REGISTRAR ASISTENCIA (alumno existente) ──────
@app.post("/asistencia")
async def registrar_asistencia(data: RegistroAsistencia):
    dni = normalizar_dni(data.dni)

    if not validar_dni(dni):
        raise HTTPException(400, "DNI inválido")
    if data.sede not in SEDES:
        raise HTTPException(400, f"Sede inválida: {data.sede}")

    # Verificar alumno
    if dni in alumnos_cache:
        alumno = alumnos_cache[dni]
        if alumno["estado"].lower() != "activo":
            raise HTTPException(403, f"{alumno['nombre']} está marcado como Inactivo")
        tipo = "activo"
        nombre   = alumno["nombre"]
        apellido = alumno["apellido"]
        telefono = alumno.get("telefono", "")
    else:
        # Buscar en alumnos_nuevos
        async with db_pool.acquire() as conn:
            row = await conn.fetchrow("SELECT * FROM alumnos_nuevos WHERE dni=$1", dni)
        if not row:
            raise HTTPException(404, "Alumno no encontrado")
        tipo     = "nuevo"
        nombre   = row["nombre"]
        apellido = row["apellido"]
        telefono = row["telefono"] or ""

    fecha, hora = get_argentina_datetime()

    async with db_pool.acquire() as conn:
        try:
            await conn.execute("""
                INSERT INTO asistencias (dni, nombre, apellido, telefono, fecha, hora, sede, tipo, metodo)
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
            """, dni, nombre, apellido, telefono, fecha, hora, data.sede, tipo, data.metodo)
        except asyncpg.UniqueViolationError:
            raise HTTPException(409, f"{nombre} ya registró asistencia hoy en {data.sede}")

    return {
        "ok": True,
        "mensaje": f"Bienvenido/a {nombre} {apellido}!",
        "alumno": {"dni": dni, "nombre": nombre, "apellido": apellido},
        "fecha": str(fecha),
        "hora": str(hora),
        "sede": data.sede,
        "tipo": tipo,
    }

# ─── REGISTRAR ALUMNO NUEVO ───────────────────────
@app.post("/alumno-nuevo")
async def registrar_alumno_nuevo(data: AlumnoNuevo):
    dni = normalizar_dni(data.dni)
    if not validar_dni(dni):
        raise HTTPException(400, "DNI inválido")
    if data.sede not in SEDES:
        raise HTTPException(400, f"Sede inválida")

    async with db_pool.acquire() as conn:
        # Guardar o ignorar si ya existe
        await conn.execute("""
            INSERT INTO alumnos_nuevos (dni, nombre, apellido, telefono, email, obs)
            VALUES ($1,$2,$3,$4,$5,$6)
            ON CONFLICT (dni) DO NOTHING
        """, dni, data.nombre, data.apellido, data.telefono, data.email, data.obs)

    # Registrar asistencia
    fecha, hora = get_argentina_datetime()
    async with db_pool.acquire() as conn:
        try:
            await conn.execute("""
                INSERT INTO asistencias (dni, nombre, apellido, telefono, fecha, hora, sede, tipo, metodo)
                VALUES ($1,$2,$3,$4,$5,$6,$7,'nuevo',$8)
            """, dni, data.nombre, data.apellido, data.telefono, fecha, hora, data.sede, data.metodo)
        except asyncpg.UniqueViolationError:
            pass  # Ya registró hoy, no es error

    return {
        "ok": True,
        "mensaje": f"Bienvenido/a {data.nombre}! Primera clase registrada.",
        "fecha": str(fecha),
        "hora": str(hora),
        "sede": data.sede,
    }

# ─── PRESENTES HOY POR SEDE ───────────────────────
@app.get("/presentes")
async def presentes_hoy(sede: Optional[str] = None):
    fecha, _ = get_argentina_datetime()
    async with db_pool.acquire() as conn:
        if sede:
            rows = await conn.fetch(
                "SELECT * FROM asistencias WHERE fecha=$1 AND sede=$2 ORDER BY hora DESC",
                fecha, sede
            )
        else:
            rows = await conn.fetch(
                "SELECT * FROM asistencias WHERE fecha=$1 ORDER BY sede, hora DESC",
                fecha
            )
    return {
        "fecha": str(fecha),
        "total": len(rows),
        "presentes": [dict(r) for r in rows],
    }

# ─── HISTORIAL ────────────────────────────────────
@app.get("/historial")
async def historial(
    dni:        Optional[str]  = None,
    sede:       Optional[str]  = None,
    fecha_desde:Optional[str]  = None,
    fecha_hasta:Optional[str]  = None,
    limit:      int            = Query(100, le=500),
    offset:     int            = 0,
):
    conditions = []
    params = []
    i = 1

    if dni:
        conditions.append(f"dni=${i}"); params.append(normalizar_dni(dni)); i+=1
    if sede:
        conditions.append(f"sede=${i}"); params.append(sede); i+=1
    if fecha_desde:
        conditions.append(f"fecha>=${i}"); params.append(date.fromisoformat(fecha_desde)); i+=1
    if fecha_hasta:
        conditions.append(f"fecha<=${i}"); params.append(date.fromisoformat(fecha_hasta)); i+=1

    where = ("WHERE " + " AND ".join(conditions)) if conditions else ""
    query = f"SELECT * FROM asistencias {where} ORDER BY fecha DESC, hora DESC LIMIT ${i} OFFSET ${i+1}"
    params += [limit, offset]

    async with db_pool.acquire() as conn:
        rows = await conn.fetch(query, *params)
        total = await conn.fetchval(f"SELECT COUNT(*) FROM asistencias {where}", *params[:-2])

    return {
        "total": total,
        "registros": [dict(r) for r in rows],
    }

# ─── ALUMNOS NUEVOS ───────────────────────────────
@app.get("/alumnos-nuevos")
async def listar_alumnos_nuevos():
    async with db_pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT an.*, COUNT(a.id) as visitas FROM alumnos_nuevos an "
            "LEFT JOIN asistencias a ON a.dni=an.dni "
            "GROUP BY an.id ORDER BY an.created_at DESC"
        )
    return {"total": len(rows), "alumnos": [dict(r) for r in rows]}

# ─── ESTADÍSTICAS ─────────────────────────────────
@app.get("/estadisticas")
async def estadisticas():
    async with db_pool.acquire() as conn:
        total = await conn.fetchval("SELECT COUNT(*) FROM asistencias")
        hoy_fecha, _ = get_argentina_datetime()
        hoy  = await conn.fetchval("SELECT COUNT(*) FROM asistencias WHERE fecha=$1", hoy_fecha)
        por_sede = await conn.fetch(
            "SELECT sede, COUNT(*) as total FROM asistencias GROUP BY sede ORDER BY total DESC"
        )
        top_alumnos = await conn.fetch(
            "SELECT dni, nombre, apellido, COUNT(*) as visitas FROM asistencias "
            "GROUP BY dni, nombre, apellido ORDER BY visitas DESC LIMIT 10"
        )
        nuevos = await conn.fetchval(
            "SELECT COUNT(*) FROM alumnos_nuevos"
        )
        por_mes = await conn.fetch(
            "SELECT TO_CHAR(fecha,'YYYY-MM') as mes, COUNT(*) as total "
            "FROM asistencias GROUP BY mes ORDER BY mes DESC LIMIT 6"
        )
    return {
        "total_asistencias": total,
        "asistencias_hoy":   hoy,
        "alumnos_nuevos":    nuevos,
        "por_sede":          [dict(r) for r in por_sede],
        "top_alumnos":       [dict(r) for r in top_alumnos],
        "por_mes":           [dict(r) for r in por_mes],
    }

# ─── EXPORTAR CSV ─────────────────────────────────
@app.get("/exportar")
async def exportar_csv(
    sede:        Optional[str] = None,
    fecha_desde: Optional[str] = None,
    fecha_hasta: Optional[str] = None,
):
    conditions = []
    params = []
    i = 1
    if sede:
        conditions.append(f"sede=${i}"); params.append(sede); i+=1
    if fecha_desde:
        conditions.append(f"fecha>=${i}"); params.append(date.fromisoformat(fecha_desde)); i+=1
    if fecha_hasta:
        conditions.append(f"fecha<=${i}"); params.append(date.fromisoformat(fecha_hasta)); i+=1

    where = ("WHERE " + " AND ".join(conditions)) if conditions else ""
    async with db_pool.acquire() as conn:
        rows = await conn.fetch(
            f"SELECT dni, apellido, nombre, telefono, fecha, hora, sede, tipo, metodo "
            f"FROM asistencias {where} ORDER BY fecha DESC, hora DESC",
            *params
        )

    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow(["DNI","Apellido","Nombre","Teléfono","Fecha","Hora","Sede","Tipo","Método"])
    for r in rows:
        writer.writerow([r["dni"], r["apellido"], r["nombre"], r["telefono"],
                         r["fecha"], r["hora"], r["sede"], r["tipo"], r["metodo"]])

    output.seek(0)
    return StreamingResponse(
        iter([output.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": "attachment; filename=asistencias_jb.csv"}
    )
