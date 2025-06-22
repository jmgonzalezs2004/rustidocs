# Solución al Problema de Pub/Sub Distribuido

## Problema Identificado

El sistema de pub/sub distribuido no estaba propagando mensajes a todos los nodos del cluster porque:

1. **Falta del protocolo gossip**: El `GossipSender` no se estaba iniciando en el `ClusterNode`
2. **Conocimiento limitado de nodos**: Cada nodo solo conocía a los nodos con los que se conectó directamente
3. **Pub/sub limitado**: Los mensajes solo se enviaban a nodos conocidos directamente

## Solución Implementada

### 1. Agregado el import del GossipSender
```rust
use crate::cluster::comms::gossip_sender::GossipSender;
```

### 2. Iniciado el protocolo gossip en ClusterNode::start()
```rust
// Iniciar protocolo gossip para diseminación de información del cluster
self.start_gossip_protocol(output_sender.clone())?;
```

### 3. Implementado el método start_gossip_protocol()
```rust
fn start_gossip_protocol(
    &self,
    _output_sender: Sender<(NodeId, SocketAddr)>,
) -> Result<(), ClusterNodeError> {
    // Usar el node_output existente
    if let Some(node_output) = &self.node_output {
        let node_output_clone = node_output.clone();
        
        // Iniciar GossipSender
        thread::Builder::new()
            .name("gossip_sender".to_string())
            .spawn(move || {
                let mut gossip_sender = GossipSender::new(node_output_clone, logger_clone);
                // k=3 nodos por mensaje, t=5 segundos entre envíos
                gossip_sender.ping(node_data_clone, known_nodes_clone, 3, 5);
            })?;
    }
    Ok(())
}
```

## Cómo Funciona la Solución

1. **Protocolo Gossip**: Cada nodo envía periódicamente (cada 5 segundos) información sobre su estado y nodos conocidos a otros nodos del cluster
2. **Diseminación de Información**: Los mensajes gossip contienen información sobre todos los nodos conocidos, permitiendo que cada nodo descubra a todos los demás
3. **Pub/sub Completo**: Una vez que todos los nodos se conocen entre sí, los mensajes pub/sub se propagan a todo el cluster

## Cómo Probar la Solución

### Escenario de Prueba
1. **Nodo1**: Iniciar como primer nodo del cluster
2. **Nodo2**: Conectar a Nodo1 como nodo conocido
3. **Nodo3**: Conectar a Nodo2 como nodo conocido
4. **Resultado esperado**: Los mensajes publicados en Nodo1 deberían llegar a Nodo3

### Pasos para Probar

1. **Iniciar Nodo1**:
   ```bash
   cargo run --bin node -- --config config/node_1.conf
   ```

2. **Iniciar Nodo2** (conectando a Nodo1):
   ```bash
   cargo run --bin node -- --config config/node_2.conf --known-node 127.0.0.1:7001
   ```

3. **Iniciar Nodo3** (conectando a Nodo2):
   ```bash
   cargo run --bin node -- --config config/node_3.conf --known-node 127.0.0.1:7002
   ```

4. **Esperar 10-15 segundos** para que el protocolo gossip propague la información

5. **Probar pub/sub**:
   - En Nodo1: `SUBSCRIBE canal`
   - En Nodo3: `SUBSCRIBE canal`
   - En Nodo1: `PUBLISH canal "mensaje de prueba"`
   - **Verificar**: El mensaje debería llegar a Nodo3

### Logs Esperados

**Nodo1**:
```
[CLUSTER_NODE] Iniciando protocolo gossip...
[GOSSIP_SENDER] Gossip sender iniciado
[DISTRIBUTED_PUBSUB] Mensaje local recibido: Publish("canal", SimpleString("mensaje de prueba"))
[NODE_OUTPUT] Mensaje pub/sub enviado a nodo2 (30 bytes)
[NODE_OUTPUT] Mensaje pub/sub enviado a nodo3 (30 bytes)
```

**Nodo3**:
```
[DISTRIBUTED_PUBSUB] Mensaje de cluster recibido: Publish { channel: "canal", message: "mensaje de prueba", source_node: "nodo1" }
[DISTRIBUTED_PUBSUB] Mensaje enviado exitosamente a cliente cliente_xxx
```

## Configuración del Gossip

- **k = 3**: Número máximo de nodos incluidos en cada mensaje gossip
- **t = 5 segundos**: Intervalo entre envíos de mensajes gossip
- **Timeout**: Los nodos se consideran desconectados después de varios intentos fallidos

## Beneficios de la Solución

1. **Escalabilidad**: El protocolo gossip permite que el cluster crezca dinámicamente
2. **Tolerancia a fallos**: Si un nodo falla, los demás siguen funcionando
3. **Consistencia eventual**: Todos los nodos eventualmente conocen a todos los demás
4. **Pub/sub completo**: Los mensajes se propagan a todo el cluster 