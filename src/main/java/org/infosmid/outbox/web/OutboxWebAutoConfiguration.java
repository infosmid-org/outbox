package org.infosmid.outbox.web;

import org.infosmid.outbox.DeliveryService;
import org.infosmid.outbox.MessageTypeService;
import org.infosmid.outbox.SubscriptionService;
import org.infosmid.outbox.OutboxAutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.web.servlet.DispatcherServlet;

/**
 * The REST API of the outbox. Spring MVC is an optional dependency: the API is offered only in a servlet web
 * application, and {@code outbox.api.enabled=false} turns it off.
 */
@AutoConfiguration(after = OutboxAutoConfiguration.class)
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
@ConditionalOnClass(DispatcherServlet.class)
@ConditionalOnProperty(prefix = "outbox.api", name = "enabled", havingValue = "true", matchIfMissing = true)
public class OutboxWebAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnBean(MessageTypeService.class)
    public MessageTypeController outboxMessageTypeController(MessageTypeService service) {
        return new MessageTypeController(service);
    }

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnBean({SubscriptionService.class, DeliveryService.class})
    public SubscriberController outboxSubscriberController(SubscriptionService subscriptions,
                                                           DeliveryService deliveries) {
        return new SubscriberController(subscriptions, deliveries);
    }

    @Bean
    @ConditionalOnMissingBean
    public OutboxApiExceptionHandler outboxApiExceptionHandler() {
        return new OutboxApiExceptionHandler();
    }
}
