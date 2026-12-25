/**
 * The Spring Boot starter: add the dependency and inject the client, set up in {@code
 * application.yml}.
 *
 * <pre>
 * ferricstore:
 *   url: ferric://127.0.0.1:6388
 *   codec: JSON
 * </pre>
 *
 * <p>Then use it in any bean:
 *
 * <pre>{@code
 * @Service
 * class Signup {
 *     private final Queue mails;
 *
 *     Signup(QueueClient queues) {
 *         mails = queues.queue("send-email");
 *     }
 *
 *     void welcome(String customerId, String address) {
 *         mails.enqueue("welcome-" + customerId, Map.of("to", address));
 *     }
 * }
 * }</pre>
 *
 * <p>{@link com.ferricstore.spring.FerricStoreAutoConfiguration} says which beans you get and how
 * to replace them, and {@link com.ferricstore.spring.FerricStoreProperties} lists every setting.
 * {@link com.ferricstore.spring.FerricStoreStateMachineAutoConfiguration} adds the adapter for
 * Spring Statemachine when that module is there too.
 */
package com.ferricstore.spring;
