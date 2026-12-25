package com.ferricstore.spring;

import com.ferricstore.Codec;
import com.ferricstore.FerricStoreClient;
import com.ferricstore.HttpTransportOptions;
import com.ferricstore.JsonCodec;
import com.ferricstore.NativeTransportOptions;
import com.ferricstore.QueueClient;
import com.ferricstore.RawCodec;
import com.ferricstore.StringCodec;
import com.ferricstore.WorkflowClient;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Gives a Spring Boot application a ready client. Add the starter to your project, and you can
 * inject a {@link FerricStoreClient}, a {@link QueueClient} and a {@link WorkflowClient}; Spring
 * closes the client when the application stops.
 *
 * <p>The settings come from {@link FerricStoreProperties}, that is, from {@code ferricstore.*} in
 * your {@code application.yml}. Whatever you define yourself wins: declare your own {@link Codec},
 * {@link HttpTransportOptions}, {@link NativeTransportOptions} or {@link FerricStoreClient} bean,
 * and it is used in place of the one made here.
 *
 * <p>Put a mail in the queue from a service of yours:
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
 *         mails.enqueue("welcome-" + customerId, address);
 *     }
 * }
 * }</pre>
 */
@AutoConfiguration
@EnableConfigurationProperties(FerricStoreProperties.class)
public class FerricStoreAutoConfiguration {
    /** Called by Spring. You do not need it. */
    @SuppressWarnings("PMD.UnnecessaryConstructor") // written out to carry its comment
    public FerricStoreAutoConfiguration() {}

    @Bean
    @ConditionalOnMissingBean
    Codec ferricStoreCodec(FerricStoreProperties properties) {
        return switch (properties.getCodec()) {
            case JSON -> new JsonCodec();
            case STRING -> new StringCodec();
            case RAW -> new RawCodec();
        };
    }

    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean
    FerricStoreClient ferricStoreClient(
            FerricStoreProperties properties,
            Codec codec,
            HttpTransportOptions httpOptions,
            NativeTransportOptions nativeOptions) {
        String url = properties.getUrl();
        String lower = url.toLowerCase(java.util.Locale.ROOT);
        return lower.startsWith("http://") || lower.startsWith("https://")
                ? FerricStoreClient.connect(url, codec, httpOptions)
                : FerricStoreClient.connect(url, codec, nativeOptions);
    }

    @Bean
    @ConditionalOnMissingBean
    HttpTransportOptions ferricStoreHttpTransportOptions(FerricStoreProperties properties) {
        FerricStoreProperties.Http http = properties.getHttp();
        HttpTransportOptions.Builder builder =
                HttpTransportOptions.builder()
                        .headers(http.getHeaders())
                        .connectTimeout(http.getConnectTimeout())
                        .requestTimeout(http.getRequestTimeout())
                        .maxRequestBytes(http.getMaxRequestBytes())
                        .maxResponseBytes(http.getMaxResponseBytes())
                        .maxBatchItems(http.getMaxBatchItems())
                        .maxConcurrentRequests(http.getMaxConcurrentRequests())
                        .maxPendingRequests(http.getMaxPendingRequests())
                        .redirects(http.getRedirects())
                        .compact(http.isCompact())
                        .allowInsecureBasicAuthentication(
                                http.isAllowInsecureBasicAuthentication());
        if (hasText(http.getBearerToken())) {
            builder.bearerToken(http.getBearerToken());
        }
        if (hasText(http.getUsername())) {
            builder.username(http.getUsername()).password(http.getPassword());
        }
        return builder.build();
    }

    @Bean
    @ConditionalOnMissingBean
    NativeTransportOptions ferricStoreNativeTransportOptions(FerricStoreProperties properties) {
        return NativeTransportOptions.builder()
                .maxPendingRequests(properties.getNative().getMaxPendingRequests())
                .build();
    }

    @Bean
    @ConditionalOnMissingBean
    QueueClient ferricStoreQueueClient(FerricStoreClient client) {
        return new QueueClient(client);
    }

    @Bean
    @ConditionalOnMissingBean
    WorkflowClient ferricStoreWorkflowClient(FerricStoreClient client) {
        return new WorkflowClient(client);
    }

    private static boolean hasText(String value) {
        return value != null && !value.isBlank();
    }
}
