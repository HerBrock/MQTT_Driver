# Servidor MQTT de pruebas

Un programa de consola que levanta un **broker MQTT** y un **simulador de estaciones** en la misma máquina. Reemplaza a Docker + Mosquitto: solo necesita el SDK de .NET 10, el mismo que usa el driver OPC UA.

## Arrancarlo

Desde la carpeta del repositorio:

```powershell
dotnet run --project tools/MqttTestServer
```

Queda escuchando en `localhost:1883` y el simulador publica cada 2 segundos. Se detiene con Ctrl+C.

| Opción | Qué hace |
| --- | --- |
| `--verbose` | Muestra cada mensaje que pasa por el broker |
| `--no-sim` | Solo el broker, sin datos simulados |
| `--interval 1000` | Cambia cada cuánto publica el simulador (ms) |
| `--port 1884` | Usa otro puerto |
| `--run-seconds 8` | Prueba automática: corre 8 s, verifica que lleguen todos los topics y sale |

La primera vez, Windows puede pedir permiso de firewall para el puerto 1883. Para pruebas en la misma PC alcanza con aceptar en redes privadas.

## Qué publica el simulador

Tres estaciones, cada una con un formato distinto, para que el driver aprenda a leer todos.

| Topic | Payload de ejemplo | Formato | QoS | Retain | Frecuencia |
| --- | --- | --- | --- | --- | --- |
| `planta/est01/temperatura` | `21.37` | Texto, número decimal | 1 | Sí | Cada intervalo |
| `planta/est01/contador` | `42` | Texto, entero | 1 | Sí | Cada intervalo |
| `planta/est01/marcha` | `true` | Texto, booleano | 1 | Sí | Cada intervalo |
| `planta/est01/modo` | `AUTO` | Texto | 1 | Sí | Cada intervalo |
| `planta/est02/datos` | `{"ts":"2026-12-12T09:00:00Z","presion":1.312,"caudal":48.2,"alarma":false}` | JSON con varias variables | 0 | No | Cada intervalo |
| `planta/est03/nivel` | `{"value":3.41,"unit":"m","ts":"2026-12-12T09:00:00Z"}` | JSON con un valor | 1 | Sí | Cada 5 intervalos |
| `planta/simulador/estado` | `online` / `offline` | Texto, con Last Will | 1 | Sí | Al conectar y al caerse |

Los números usan siempre punto decimal, aunque Windows esté configurado en español.

## Verlo funcionar

1. Instalar [MQTT Explorer](https://mqtt-explorer.com/) (gratis, Windows/Linux/Mac).
2. Conectarse a host `localhost`, puerto `1883`, sin usuario.
3. Ver el árbol `planta/...` actualizándose. Así se verá el modo explorador del driver.

Experimentos para fijar los conceptos:

- Desconectar MQTT Explorer y volver a conectar: EST01 y EST03 aparecen al instante (retenidos), EST02 tarda hasta el próximo mensaje.
- Arrancar con `--verbose` y mirar en la consola qué clientes se conectan y a qué se suscriben.
- En MQTT Explorer, publicar a mano en `planta/prueba` y ver el mensaje en la consola del servidor.
