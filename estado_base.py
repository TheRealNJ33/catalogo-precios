"""Consulta de SOLO LECTURA: cuántos productos de cada proveedor se actualizaron en la base de datos
desde el lunes de una campaña semanal. Sirve para que el informe semanal reconozca a Vidri aunque se
haya raspado en un computador local (de donde GitHub no recibe los logs).

    python estado_base.py --run-id catalogo-2026-W50 --salida datos/catalogo-2026-W50/estado_base.json

Usa SUPABASE_DB_PASSWORD (y, si existen, SUPABASE_SSLMODE / SUPABASE_SSLROOTCERT) como importar_productos.py.
Nunca escribe en la base: la transacción es de solo lectura. Códigos: 0 = correcto; 1 = fallo.
"""
import argparse
import json
import os
import re
import sys
from datetime import date, datetime, timezone
from pathlib import Path


def lunes_de(run_id):
    m = re.fullmatch(r'catalogo-(\d{4})-W(\d{2})', run_id)
    if not m:
        raise ValueError('--run-id debe tener la forma catalogo-AAAA-WNN')
    return date.fromisocalendar(int(m.group(1)), int(m.group(2)), 1)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--salida', type=Path, required=True)
    parser.add_argument('--conexion', type=Path, default=Path(__file__).with_name('conexion.json'))
    args = parser.parse_args()
    try:
        import psycopg
        from importar_productos import read_config
        desde = lunes_de(args.run_id)
        password = os.environ.get('SUPABASE_DB_PASSWORD')
        if not password:
            raise ValueError('Falta SUPABASE_DB_PASSWORD')
        config = read_config(args.conexion)
        sslmode = os.environ.get('SUPABASE_SSLMODE', 'require')
        opciones = {'sslmode': sslmode}
        if os.environ.get('SUPABASE_SSLROOTCERT'):
            opciones['sslrootcert'] = os.environ['SUPABASE_SSLROOTCERT']
        with psycopg.connect(**config, password=password, **opciones, connect_timeout=15,
                             application_name='estado_base') as conn:
            conn.read_only = True
            with conn.cursor() as cur:
                cur.execute("set local statement_timeout = '60s'")
                cur.execute("""
                    select proveedor, count(*), count(*) filter (where fecha_consulta >= %s),
                           max(fecha_consulta)
                    from public.productos group by proveedor order by proveedor
                """, (desde,))
                filas = cur.fetchall()
        resultado = {
            'run_id': args.run_id, 'desde': desde.isoformat(),
            'generado_en': datetime.now(timezone.utc).isoformat(timespec='seconds'),
            'proveedores': {p: {'total': total, 'desde_inicio': recientes,
                                'ultima_fecha': ultima.isoformat() if ultima else None}
                            for p, total, recientes, ultima in filas},
        }
        args.salida.parent.mkdir(parents=True, exist_ok=True)
        args.salida.write_text(json.dumps(resultado, ensure_ascii=False, indent=2), encoding='utf-8')
        print(json.dumps(resultado, ensure_ascii=False))
        return 0
    except Exception as exc:  # noqa: BLE001 - no imprimir contraseñas ni objetos de conexión
        print(f'ERROR: no se pudo consultar el estado de la base ({type(exc).__name__}).', file=sys.stderr)
        return 1


if __name__ == '__main__':
    sys.exit(main())
