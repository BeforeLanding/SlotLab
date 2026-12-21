package dev.slotlab.notification.rabbit;

import dev.slotlab.notification.config.OutboxProperties;
import org.springframework.amqp.core.AcknowledgeMode;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
@ConditionalOnProperty(prefix = "slotlab.outbox", name = "transport", havingValue = "rabbitmq")
public class RabbitTopologyConfig {

    public static final String LISTENER_FACTORY_BEAN = "slotlabRabbitListenerContainerFactory";

    @Bean
    public DirectExchange slotlabEventsExchange(OutboxProperties properties) {
        return new DirectExchange(properties.getRabbit().getExchange(), true, false);
    }

    @Bean
    public DirectExchange slotlabDeadLetterExchange(OutboxProperties properties) {
        return new DirectExchange(properties.getRabbit().getDlxExchange(), true, false);
    }

    @Bean
    public Queue slotlabNotificationsQueue(OutboxProperties properties) {
        return QueueBuilder.durable(properties.getRabbit().getQueue())
                .withArgument("x-dead-letter-exchange", properties.getRabbit().getDlxExchange())
                .withArgument("x-dead-letter-routing-key", properties.getRabbit().getDlqRoutingKey())
                .build();
    }

    @Bean
    public Queue slotlabNotificationsDlq(OutboxProperties properties) {
        return QueueBuilder.durable(properties.getRabbit().getDlqQueue()).build();
    }

    @Bean
    public Binding slotlabNotificationsBinding(
            Queue slotlabNotificationsQueue,
            DirectExchange slotlabEventsExchange,
            OutboxProperties properties
    ) {
        return BindingBuilder.bind(slotlabNotificationsQueue)
                .to(slotlabEventsExchange)
                .with(properties.getRabbit().getRoutingKey());
    }

    @Bean
    public Binding slotlabNotificationsDlqBinding(
            Queue slotlabNotificationsDlq,
            DirectExchange slotlabDeadLetterExchange,
            OutboxProperties properties
    ) {
        return BindingBuilder.bind(slotlabNotificationsDlq)
                .to(slotlabDeadLetterExchange)
                .with(properties.getRabbit().getDlqRoutingKey());
    }

    @Bean(LISTENER_FACTORY_BEAN)
    public SimpleRabbitListenerContainerFactory slotlabRabbitListenerContainerFactory(
            ConnectionFactory connectionFactory,
            OutboxProperties properties
    ) {
        SimpleRabbitListenerContainerFactory factory = new SimpleRabbitListenerContainerFactory();
        factory.setConnectionFactory(connectionFactory);
        factory.setAcknowledgeMode(AcknowledgeMode.MANUAL);
        factory.setDefaultRequeueRejected(false);
        factory.setPrefetchCount(10);
        factory.setAutoStartup(properties.getRabbit().isListenerEnabled());
        return factory;
    }
}
