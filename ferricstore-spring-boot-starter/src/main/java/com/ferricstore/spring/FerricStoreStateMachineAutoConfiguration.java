package com.ferricstore.spring;

import com.ferricstore.spring.statemachine.FerricFlowStateMachine;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnSingleCandidate;
import org.springframework.context.annotation.Bean;
import org.springframework.statemachine.config.StateMachineFactory;

/**
 * Gives a Spring Boot application a ready {@link FerricFlowStateMachine}, when it has exactly one
 * {@link StateMachineFactory}. It uses the default states: {@code completed} ends the Flow well,
 * {@code failed} ends it as failed.
 *
 * <p>For other states, define a {@link FerricFlowStateMachine} bean of your own; it is then used
 * instead:
 *
 * <pre>{@code
 * @Configuration
 * class OrderFlowConfiguration {
 *     @Bean
 *     FerricFlowStateMachine orderFlow(StateMachineFactory<String, String> orders) {
 *         return FerricFlowStateMachine.builder(orders)
 *                 .completeState("delivered")
 *                 .failState("lost")
 *                 .build();
 *     }
 * }
 * }</pre>
 */
@AutoConfiguration(after = FerricStoreAutoConfiguration.class)
@ConditionalOnClass({FerricFlowStateMachine.class, StateMachineFactory.class})
public class FerricStoreStateMachineAutoConfiguration {
    /** Called by Spring. You do not need it. */
    @SuppressWarnings("PMD.UnnecessaryConstructor") // written out to carry its comment
    public FerricStoreStateMachineAutoConfiguration() {}

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnSingleCandidate(StateMachineFactory.class)
    FerricFlowStateMachine ferricFlowStateMachine(StateMachineFactory<String, String> factory) {
        return FerricFlowStateMachine.builder(factory).build();
    }
}
