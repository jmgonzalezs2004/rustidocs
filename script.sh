#!/bin/bash

# Crear directorio para logs si no existe
mkdir -p logs

# Iniciar el primer nodo (master)
cargo run --bin node nodes/node1.conf
echo "Iniciando nodo 1 (master)..."
sleep 10  # Esperar a que el primer nodo inicie

# Iniciar los nodos restantes
for i in {2..9}
do
    cargo run --bin node nodes/node_${i}/node_${i}.conf 127.0.0.1:7001
    echo "Iniciando nodo ${i}..."
    sleep 5  # Pequeña pausa entre nodos
done

echo "Todos los nodos han sido iniciados"
echo "Los logs están disponibles en el directorio logs/"
echo "Para ver los logs en tiempo real: tail -f logs/node*.log"
