package documentation;

import com.ferricstore.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.function.Consumer;
import org.springframework.statemachine.config.StateMachineFactory;

/** The names that short documentation examples use without declaring them. */
@SuppressWarnings("all")
public final class ExampleNames {
    public record Order(String order_id, int total) {}

    /** The workflow that docs/testing.md tests. */
    public static final class Orders {
        public static Workflow workflow(FerricStoreClient client, Consumer<String> charge) { return null; }
    }

    public static FerricStoreClient client;
    public static StateMachineFactory<String, String> machines;
    public static byte[] stored = "{\"order_id\":\"order-1001\",\"total\":42}".getBytes(StandardCharsets.UTF_8);
    public static byte[] response = new byte[512];
    public static String customerEmail = "ada@example.com";
    public static Instant couponEnd = Instant.parse("2030-04-01T00:00:00Z");

    private static int rounds;

    private ExampleNames() {}

    public static byte[] gzip(byte[] bytes) { return bytes; }
    public static byte[] gunzip(byte[] bytes) { return bytes; }
    public static void redirectToLogin() {}
    public static void sendDailyReport() {}
    public static void showMaintenancePage() {}
    public static void warnAboutLargeReport() {}
    public static void warnAboutLogout() {}
    public static void showCart(Map<?, ?> cart) {}
    public static void importPrices(List<?> namesAndPrices) {}
    public static void print(String file) {}
    public static void sendEmail(String address) {}
    public static void startJob(Object job) {}
    public static boolean running() { return ++rounds < 3; }
    public static String handleEntries(List<?> answer) { return "0"; }
    public static List<String> sendMails(Object answer) { return List.of("1700000000000-0"); }
    public static void createAccount(String email) {}
}
