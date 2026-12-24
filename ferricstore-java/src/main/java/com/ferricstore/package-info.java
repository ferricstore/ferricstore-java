/**
 * The client for FerricStore and ferricstore2: work that must not get lost when a process dies, and
 * the key-value stores beside it.
 *
 * <p>A <em>Flow</em> is one piece of work, such as an order or a mail. The server keeps it, hands
 * it to one worker at a time, tries again when it fails, and gives it to the next worker when one
 * goes away. Your Java code does the work.
 *
 * <p>Put a mail in a queue, and send it:
 *
 * <pre>{@code
 * try (FerricStoreClient client =
 *         FerricStoreClient.connect("ferric://127.0.0.1:6388", new JsonCodec())) {
 *     Queue mails = new QueueClient(client).queue("send-email");
 *     mails.enqueue("welcome-ann", Map.of("to", "ann@example.com"));
 *     mails.worker("mailer-1").runOnce(mail -> {
 *         System.out.println("sending a mail: " + mail.payload());
 *         return "sent";
 *     });
 * }
 * }</pre>
 *
 * <h2>Where to begin</h2>
 *
 * <ul>
 *   <li>{@link com.ferricstore.FerricStoreClient} is the connection. One is enough for a program.
 *   <li>{@link com.ferricstore.QueueClient} is for work with one step, {@link
 *       com.ferricstore.WorkflowClient} for work with several.
 *   <li>{@link com.ferricstore.Outcomes} says what happens to a Flow after a handler: done, try
 *       again, next state, failed.
 *   <li>{@link com.ferricstore.JsonCodec} turns your objects into the bytes the server keeps. Pass
 *       it when you connect: the default takes bytes only.
 *   <li>{@link com.ferricstore.FlowSchedules} starts Flows at a time, {@link
 *       com.ferricstore.FlowGovernance} keeps budgets, limits and approvals, and {@link
 *       com.ferricstore.FlowInsights} counts Flows for a dashboard.
 *   <li>{@link com.ferricstore.KeyValueStore}, {@link com.ferricstore.HashStore}, {@link
 *       com.ferricstore.StreamStore} and the other stores are for data beside your Flows. They need
 *       the FerricStore (Elixir) server; ferricstore2 has only Flows.
 *   <li>{@link com.ferricstore.FerricStoreException} is what every method throws when the server or
 *       the network says no.
 * </ul>
 *
 * <p>The guides, from a quickstart to going live, are in the {@code docs} directory of the
 * repository.
 */
package com.ferricstore;
