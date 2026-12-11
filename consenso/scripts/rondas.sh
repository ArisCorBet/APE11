#!/usr/bin/env bash
#
# Script de rondas de consenso (Parte 3).
# Uso: bash consenso/scripts/rondas.sh <etiqueta> [numero_de_rondas]
#
# Envía rondas a http://localhost:9101/consenso/ronda (nodo1, puerto publicado 9101),
# alternando una noticia válida (score 0.9, voto honesto esperado SI) y una inválida
# (score 0.3, voto honesto esperado NO), con títulos distintos.
#
# Imprime una tabla legible y guarda un CSV en consenso/resultados/<etiqueta>.csv.
#
# Solo usa bash, curl y python3.

set -euo pipefail

if [ $# -lt 1 ]; then
    echo "Uso: bash $0 <etiqueta> [numero_de_rondas]" >&2
    exit 1
fi

ETIQUETA="$1"
NUM_RONDAS="${2:-6}"
BASE="http://localhost:9101/consenso/ronda"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
OUTDIR="$PROJECT_ROOT/resultados"
mkdir -p "$OUTDIR"
CSV="$OUTDIR/$ETIQUETA.csv"

# Cabecera del CSV.
printf 'ronda,etiqueta,esperado,votos_coordinador,decision,decisiones_locales,consenso_honestos,consistente,contradictorios,duracion_ms\n' > "$CSV"

# Cabecera de la tabla legible.
printf "%-6s | %-10s | %-36s | %-20s | %-34s | %-17s | %s\n" \
    "Ronda" "Esperado" "Votos coord. (N1,N2,N3,N4)" "Decisión coord." "Decisiones locales (N1,N2,N3,N4)" "Consenso honestos" "Contradictorios"
printf -- "------+------------+--------------------------------------+--------------------+----------------------------------+-------------------+------------\n"

for ((i = 1; i <= NUM_RONDAS; i++)); do
    if (( i % 2 == 1 )); then
        titulo="Noticia valida $i"
        score=0.9
        esperado="SI"
    else
        titulo="Noticia invalida $i"
        score=0.3
        esperado="NO"
    fi

    body=$(printf '{"articulo":{"article_id":"a%s","title":"%s","category":"economia","score":%s}}' \
        "$i" "$titulo" "$score")

    resp=$(curl -s -X POST "$BASE" -H 'Content-Type: application/json' -d "$body" || echo '{}')

    # Extrae campos del JSON de respuesta con python3.
    IFS='|' read -r votos_coordinador decision decisiones_locales consenso_honestos consistente contradictorios duracion_ms < <(
        python3 - "$resp" <<'PY'
import json, sys
try:
    r = json.loads(sys.argv[1])
except Exception:
    r = {}
if not isinstance(r, dict):
    r = {}
vr = r.get("votos_recibidos", {}) or {}
votos = ",".join(str(vr.get(str(k), "-")) for k in range(1, 5))
dl = r.get("decisiones_locales", {}) or {}
locales = ",".join(str(dl.get(str(k), "-")) for k in range(1, 5))
contr = r.get("emisores_contradictorios", []) or []
contr_str = ",".join(str(x) for x in contr)
print("|".join([
    votos,
    str(r.get("decision", "-")),
    locales,
    str(r.get("consenso_honestos", "-")),
    str(r.get("consistente", "-")),
    contr_str,
    str(r.get("duracion_ms", "-")),
]))
PY
    )

    if [ -z "$contradictorios" ]; then
        contradictorios="-"
    fi

    # Fila de la tabla.
    printf "%-6s | %-10s | %-36s | %-20s | %-34s | %-17s | %s\n" \
        "$i" "$esperado" "$votos_coordinador" "$decision" "$decisiones_locales" "$consenso_honestos" "$contradictorios"

    # Fila del CSV (campos entre comillas para ser CSV válido aunque contengan comas).
    csv_q() { printf '"%s"' "$1"; }
    {
        csv_q "$i"; printf ','
        csv_q "$ETIQUETA"; printf ','
        csv_q "$esperado"; printf ','
        csv_q "$votos_coordinador"; printf ','
        csv_q "$decision"; printf ','
        csv_q "$decisiones_locales"; printf ','
        csv_q "$consenso_honestos"; printf ','
        csv_q "$consistente"; printf ','
        csv_q "$contradictorios"; printf ','
        csv_q "$duracion_ms"; printf '\n'
    } >> "$CSV"
done

echo
echo "CSV guardado en: $CSV"
