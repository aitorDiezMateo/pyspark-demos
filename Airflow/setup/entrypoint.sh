#!/bin/bash
# Aumentar límite de archivos abiertos
ulimit -n 100000

# Ejecutar el comando que se pase al contenedor
exec "$@"
