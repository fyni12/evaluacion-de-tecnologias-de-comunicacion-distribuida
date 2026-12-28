# Indice

- [tecnologias](#tecnologias)




# Tecnologias

## Generales
- openJDK 21.0.13
- maven 3.10
- python 3.13.17

## GRPC
- gRPC 1.85

## Redpanda
- kafka-clients python:2.16.1 | java:4.1
- latest redpanda broker docker image

## RabbitMQ
- rabbitmq-amqp-python-client 1.0.2
- amqp-client 1.7 (para java)
- latest rabbitmq broker docker image

## ZeroMQ
- JeroMQ 0.6.0
- pyzmq 27.3.0

## Cyclone DDS
- cyclonedds python:11.1.0 | java:11.1.0

## Fastapi
- uvicorn 0.58.0
- fastapi 0.168.1
- websockets 17.4
- okhttp 4.12.0

---

# Ejecucion
## Ejecucion local (pruebas)

para ejecutar en local nuestro codigo lo unico que teneos que hacer es leventar el contenedor pertinente.

Lo primero que tenemos que hacer es construir la imagen que queremos levantar

```bash
cd docker build -t {nombre imagen} src/docker/{tecnologia}
```

luego procedemos a levantarla con parametros de ejecución

```
docker run --name {containername} -p {puerto host}:{puerto contenedor} -e PORT="{puerto}" -e HOST="{host kafka}" {image}
```


|variable |descripcion|
|---------|-----------|
|mode|modo de ejecución, puede ser sender/receiber|
|HOST|hosts que permite la maquina|
|PORT|puerto en el que se espera que corra la maquina|

# Seguridad

toda la informacion referente a la generacion de certificados se encuentra en ``./security``







