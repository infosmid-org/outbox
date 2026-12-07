package org.infosmid.outbox;

import liquibase.integration.spring.SpringLiquibase;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ResourceLoader;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;

/**
 * Auto-configuration for the outbox starter.
 *
 * <p>Active whenever a {@link DataSource} and {@link JdbcTemplate} are present and
 * {@code outbox.enabled} is not false. The relay is only created when the application supplies
 * an {@link OutboxHandler}; a library that publishes events but does not consume them does not
 * need one.
 */
@AutoConfiguration
@ConditionalOnClass({JdbcTemplate.class, DataSource.class})
@ConditionalOnProperty(prefix = "outbox", name = "enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(OutboxProperties.class)
public class OutboxAutoConfiguration {

    private static final Logger log = LoggerFactory.getLogger(OutboxAutoConfiguration.class);

    @Bean
    @ConditionalOnMissingBean
    public JdbcOutboxMessageRepository outboxMessageRepository(JdbcTemplate jdbc) {
        return new JdbcOutboxMessageRepository(jdbc);
    }

    @Bean
    @ConditionalOnMissingBean
    public OutboxPublisher outboxPublisher(JdbcOutboxMessageRepository repository, DataSource dataSource,
                                           ObjectProvider<PlatformTransactionManager> transactionManager,
                                           OutboxProperties properties, ObjectProvider<OutboxSignal> signals) {
        return new JdbcOutboxPublisher(repository,
                transactionManager.getIfAvailable(() -> new DataSourceTransactionManager(dataSource)),
                properties.getMessageSizeLimit(), signals);
    }

    @Bean
    @ConditionalOnMissingBean
    public JdbcMessageTypeRepository messageTypeRepository(JdbcTemplate jdbc) {
        return new JdbcMessageTypeRepository(jdbc);
    }

    @Bean
    @ConditionalOnMissingBean
    public RelayHandlerImplementations relayHandlerImplementations(
            ObjectProvider<RelayHandlerImplementation> implementations,
            ObjectProvider<SubscriptionWaiter> waiter) {
        return new RelayHandlerImplementations(implementations.orderedStream().toList(),
                waiter.getIfAvailable());
    }

    @Bean
    @ConditionalOnMissingBean
    public JdbcOutboxRelayRepository outboxRelayRepository(JdbcTemplate jdbc) {
        return new JdbcOutboxRelayRepository(jdbc);
    }

    @Bean
    @ConditionalOnMissingBean
    public RelayService relayService(JdbcOutboxRelayRepository repository,
                                     RelayHandlerImplementations handlers,
                                     OutboxProperties properties,
                                     DataSource dataSource,
                                     ObjectProvider<PlatformTransactionManager> transactionManager) {
        return new RelayService(repository, handlers, properties.getRetry().toSettings(),
                properties.getRelayMessageAge(),
                transactionManager.getIfAvailable(() -> new DataSourceTransactionManager(dataSource)));
    }

    @Bean
    @ConditionalOnMissingBean
    public MessageTypeService messageTypeService(JdbcMessageTypeRepository repository,
                                                 RelayHandlerImplementations handlers, OutboxProperties properties,
                                                 DataSource dataSource,
                                                 ObjectProvider<PlatformTransactionManager> transactionManager) {
        return new MessageTypeService(repository, handlers, properties.getRelayMessageAge(),
                transactionManager.getIfAvailable(() -> new DataSourceTransactionManager(dataSource)));
    }

    @Bean
    @ConditionalOnMissingBean
    public JdbcDeliveryRepository deliveryRepository(JdbcTemplate jdbc) {
        return new JdbcDeliveryRepository(jdbc);
    }

    @Bean
    @ConditionalOnMissingBean
    public SubscriptionWaiter subscriptionWaiter() {
        return new SubscriptionWaiter();
    }

    @Bean
    @ConditionalOnMissingBean
    public DeliveryService deliveryService(JdbcDeliveryRepository repository, OutboxProperties properties,
                                           DataSource dataSource,
                                           ObjectProvider<PlatformTransactionManager> transactionManager) {
        return new DeliveryService(repository, properties.getRetry().toSettings(),
                transactionManager.getIfAvailable(() -> new DataSourceTransactionManager(dataSource)));
    }

    @Bean
    @ConditionalOnMissingBean
    public SubscriptionService subscriptionService(JdbcDeliveryRepository repository,
                                                   JdbcOutboxMessageRepository messageRepository,
                                                   DeliveryService deliveries, SubscriptionWaiter waiter,
                                                   OutboxProperties properties, DataSource dataSource,
                                                   ObjectProvider<PlatformTransactionManager> transactionManager) {
        return new SubscriptionService(repository, messageRepository, deliveries, waiter,
                properties.getReplySizeLimit().toBytes(), properties.getSubscribe().getReservationGrace(),
                properties.getSubscribe().getPollInterval(),
                transactionManager.getIfAvailable(() -> new DataSourceTransactionManager(dataSource)));
    }

    @Bean
    @ConditionalOnMissingBean
    public OutboxLeaseRepository outboxLeaseRepository(JdbcTemplate jdbc) {
        return new JdbcOutboxLeaseRepository(jdbc);
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnProperty(prefix = "outbox.relay", name = "enabled", havingValue = "true")
    static class RelayConfiguration {

        @Bean
        @ConditionalOnMissingBean
        public OutboxRelay outboxRelay(RelayService relayService, OutboxProperties properties,
                                       DataSource dataSource) {
            return new OutboxRelay(relayService, properties, dataSource);
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnBean(OutboxHandler.class)
    static class LegacyRelayConfiguration {

        @Bean
        @ConditionalOnMissingBean
        public OutboxRelay legacyOutboxRelay(RelayService relayService, OutboxProperties properties,
                                             DataSource dataSource) {
            return new OutboxRelay(relayService, properties, dataSource);
        }
    }

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "outbox.wakeup", name = "enabled", havingValue = "true")
    @ConditionalOnBean(OutboxRelay.class)
    public PgNotifyWakeup outboxWakeup(DataSource dataSource, OutboxRelay relay,
                                       OutboxProperties properties) {
        return new PgNotifyWakeup(dataSource, relay, properties.getWakeup().getChannel());
    }

    /** The bundled Liquibase changelog that creates the outbox tables, indexes and trigger. */
    public static final String CHANGELOG = "classpath:db/changelog/outbox/db.changelog-master.xml";

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnProperty(prefix = "outbox.schema", name = "initialize", havingValue = "true")
    @ConditionalOnClass(name = "liquibase.integration.spring.SpringLiquibase")
    static class LiquibaseSchemaConfiguration {

        @Bean
        @ConditionalOnMissingBean
        OutboxSchemaInitializer outboxSchemaInitializer(DataSource dataSource, ResourceLoader resourceLoader) {
            return new OutboxSchemaInitializer(dataSource, resourceLoader);
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnProperty(prefix = "outbox.schema", name = "initialize", havingValue = "true")
    @ConditionalOnMissingClass("liquibase.integration.spring.SpringLiquibase")
    static class MissingLiquibaseConfiguration {

        MissingLiquibaseConfiguration() {
            throw new IllegalStateException("outbox.schema.initialize=true requires org.liquibase:liquibase-core "
                    + "on the classpath");
        }
    }

    /**
     * Applies {@link #CHANGELOG} when {@code outbox.schema.initialize} is true.
     *
     * <p>Wraps its own {@link SpringLiquibase} instead of exposing one as a bean: a
     * {@code SpringLiquibase} bean would make Spring Boot skip the application's own Liquibase
     * auto-configuration.
     */
    public static final class OutboxSchemaInitializer implements InitializingBean {

        private final DataSource dataSource;
        private final ResourceLoader resourceLoader;

        OutboxSchemaInitializer(DataSource dataSource, ResourceLoader resourceLoader) {
            this.dataSource = dataSource;
            this.resourceLoader = resourceLoader;
        }

        @Override
        public void afterPropertiesSet() throws Exception {
            SpringLiquibase liquibase = new SpringLiquibase();
            liquibase.setDataSource(dataSource);
            liquibase.setChangeLog(CHANGELOG);
            liquibase.setResourceLoader(resourceLoader);
            liquibase.afterPropertiesSet();
            log.info("outbox schema created or verified");
        }
    }
}
