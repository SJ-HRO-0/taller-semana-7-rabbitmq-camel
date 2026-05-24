package com.taller.rabbitmq;

import org.apache.camel.builder.RouteBuilder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class PedidoRoutes extends RouteBuilder {

    private static final String COLA = "integracion.pedidos.creados";
    private static final String EXCHANGE = "integracion.pedidos";

    @Value("${taller.modo:productor}")
    private String modo;

    @Override
    public void configure() {

        if ("productor".equalsIgnoreCase(modo) || "completo".equalsIgnoreCase(modo)) {
            from("file:input?include=pedido-creado.json&noop=true&delay=1000")
                .routeId("ruta-productora-pedido-creado")
                .convertBodyTo(String.class)
                .log("PRODUCTOR - Archivo JSON leido: ${body}")
                .to("spring-rabbitmq:" + EXCHANGE
                    + "?queues=" + COLA
                    + "&routingKey=" + COLA
                    + "&autoDeclareProducer=true"
                    + "&arg.queue.durable=true")
                .log("PRODUCTOR - Mensaje publicado en RabbitMQ. Cola: " + COLA);
        }

        if ("consumidor".equalsIgnoreCase(modo) || "completo".equalsIgnoreCase(modo)) {
            from("spring-rabbitmq:" + EXCHANGE
                    + "?queues=" + COLA
                    + "&routingKey=" + COLA
                    + "&exchangeType=direct"
                    + "&autoDeclare=true"
                    + "&arg.queue.durable=true")
                .routeId("ruta-consumidora-pedido-creado")
                .convertBodyTo(String.class)
                .log("CONSUMIDOR - Mensaje recibido desde RabbitMQ: ${body}")
                .to("file:output?fileName=pedido-consumido.json")
                .log("CONSUMIDOR - Archivo generado en output/pedido-consumido.json");
        }
    }
}
