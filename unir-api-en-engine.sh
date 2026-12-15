#!/usr/bin/env bash
# Mueve los controladores REST de streamforge-api al modulo streamforge-engine y elimina
# el modulo api, de modo que `mvn spring-boot:run -pl streamforge-engine` sirva tambien los
# endpoints. Ejecutalo desde la raiz del repositorio con el arbol de trabajo limpio.
set -euo pipefail

A=streamforge-api/src/main/java/dev/streamforge/api
E=streamforge-engine/src/main/java/dev/streamforge/engine/api

[ -d "$A/controller" ] || { echo "ERROR: no encuentro $A/controller (ejecutalo en la raiz del repo)"; exit 1; }
git diff --quiet && git diff --cached --quiet || { echo "ERROR: hay cambios sin commitear"; exit 1; }

mkdir -p "$E"
git mv "$A/controller" "$E/controller"
git mv "$A/dto"        "$E/dto"

# paquete dev.streamforge.api -> dev.streamforge.engine.api (declaraciones e imports)
find "$E" -name '*.java' -print0 | xargs -0 sed -i 's/dev\.streamforge\.api/dev.streamforge.engine.api/g'

git rm -r -q streamforge-api
sed -i '/<module>streamforge-api<\/module>/d' pom.xml

echo "Listo. Controladores en $E"
echo "Siguiente: mvn -q compile"
