# Taller de Programación - Grupo X

**Consigna:**  
[RustiDocs - 1C 25](https://taller-1-fiuba-rust.github.io/proyecto/25C1/proyecto.html)

Este proyecto implementa una aplicación de edición de documentos colaborativa y una base de datos tipo Redis Cluster, permitiendo almacenamiento distribuido, persistencia y operaciones concurrentes.

---

## Integrantes

- **Bercellini, Erika** - [erikabercellini](https://github.com/erikabercellini)
- **Bossi, Franco** - [FrancoBossi](https://github.com/FrancoBossi)
- **Campillay, Edgar Matías** - [EdCampi](https://github.com/EdCampi)
- **González Segura, Juan Manuel** - [undragonIII](https://github.com/undragonIII)

**Corrector:** Agustín Firmapaz

---

## ¿Cómo compilar?

Desde la raíz del proyecto, ejecutar:

```sh
cargo build
```

---

## ¿Cómo ejecutar?

### Forma de ejecución

**Nota:** La forma de ejecución final de la aplicación aún no está definida. Esta sección se completará cuando se implemente la interfaz de usuario final.

```sh
# Comando de ejecución final (por definir)
# cargo run --bin <nombre_del_binario_final>
```

#### Nodos de base de datos (Redis Cluster)

##### Iniciar nodo:

```sh
cargo run --bin node <conf_file>
```

##### Unirse a un cluster existente:

```sh
cargo run --bin node <conf_file> <ip>:<port>
```

> Puedes crear tantos nodos como desees. Para cada nodo, debes crear previamente un archivo de configuración (ver carpeta `nodes/` para ejemplos). Para ejecutar el nodo, pasar ubicación del archivo de configuración del nodo y el puerto de un nodo preexistente en el cluster(siempre que no estemos ejecutando el primer nodo del clúster).

###### Levantar topología de 9 nodos

El cluster está diseñado para equilibrarse por cada nuevo nodo agregado al mismo,
de esa manera se puede conseguir automáticamente la topología propuesta por la
cátedra.

<div style="text-align: center;"><img src="utils/assets/redis_cluster.png" alt="Redis Cluster" width="750"></div>

```sh
cargo run --bin node ./utils/nodes/node_1/node_1.conf
```

```sh
cargo run --bin node ./utils/nodes/node_2/node_2.conf 127.0.0.1:7001
```

```sh
cargo run --bin node ./utils/nodes/node_3/node_3.conf 127.0.0.1:7002
```

```sh
cargo run --bin node ./utils/nodes/node_4/node_4.conf 127.0.0.1:7003
```

```sh
cargo run --bin node ./utils/nodes/node_5/node_5.conf 127.0.0.1:7004
```

```sh
cargo run --bin node ./utils/nodes/node_6/node_6.conf 127.0.0.1:7005
```

```sh
cargo run --bin node ./utils/nodes/node_7/node_7.conf 127.0.0.1:7006
```

```sh
cargo run --bin node ./utils/nodes/node_8/node_8.conf 127.0.0.1:7007
```

```sh
cargo run --bin node ./utils/nodes/node_9/node_9.conf 127.0.0.1:7008
```

#### Microservicio

Para lanzar el microservicio y permitir a los clientes la sincronización
es necesario correr el binario "microservice":

```sh
cargo run --bin microservice
```

NOTA: Por defecto se conecta al nodo 7001 de localhost, pero se puede cambiar en la línea 10 del binario.

#### Interfaz gráfica (entrega intermedia)

Para lanzar la interfaz gráfica porvisoria de la aplicación (usada en entrega intermedia):

```sh
cargo run --bin old_interfaz <puerto>
```

Ejemplo:

```sh
cargo run --bin old_interfaz 8080
```

#### Interfaz gráfica (entrega final)

Para lanzar la aplicación de edición de texto:

```sh
cargo run --bin interfaz <client_id>
```

NOTA: Notar que antes es necesario tener el microservicio corriendo.

Ejemplo:

```sh
cargo run --bin interfaz 01
```

> Asegurarse de lanzar la interfaz gráfica una vez ya inicializado el nodo.

##### Simulación de clientes

Cada interfaz gráfica se conecta a un nodo y funciona como si fuera un cliente. Un mismo nodo puede recibir múltiples conexiones, lo que permite simular varios clientes simultáneamente.

En la entrega intermedia, la interacción entre nodos no estaba implementada. Ahora, sin embargo, el sistema permite que múltiples nodos se comuniquen correctamente entre sí. Por lo tanto, al ejecutar los binarios de nodos se demuestra el funcionamiento conjunto de todos los nodos del clúster.

---

## ¿Cómo correr los tests?

### Correr **todos** los tests (unitarios + integración)

```sh
cargo test
```

---

### Correr **solo los tests unitarios** (los que están dentro de los módulos del código fuente)

```sh
cargo test --lib
```

---

### Correr **solo los tests de integración** (los que están en la carpeta `tests/`)

```sh
cargo test --tests
```

O bien, para un archivo específico de integración:

```sh
cargo test --test command_integration_tests
```

Para correr un test específico de integración:

```sh
cargo test --test command_integration_tests nombre_del_test
```

---

## Notas

- Los archivos de configuración de nodos se encuentran en la carpeta `nodes/`.
- Los logs y archivos de persistencia se generan en la raíz del proyecto o en los directorios configurados.
- Para pruebas de cluster, asegúrate de que los puertos y direcciones IP no estén en uso y sean accesibles entre los nodos.
- La información de ejecución de nodos e interfaz corresponde a la entrega intermedia y sirve como referencia para entender cómo se conectan los nodos y interactúan entre sí.
