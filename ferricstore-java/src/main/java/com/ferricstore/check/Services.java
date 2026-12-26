package com.ferricstore.check;

import com.sun.source.tree.ExpressionTree;
import com.sun.source.tree.MethodInvocationTree;
import com.sun.source.tree.NewClassTree;
import com.sun.source.tree.Tree;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;
import javax.lang.model.element.ExecutableElement;
import javax.lang.model.element.TypeElement;

/**
 * Knows the calls that are not safe to repeat. The list is short on purpose. A call that is not in
 * it is not told about.
 */
final class Services {
    private static final String REQUEST = "sends the request a second time";
    private static final String MAIL = "sends the mail a second time";
    private static final String MESSAGE = "sends the message a second time";
    private static final String HEADER = ".header(\"Idempotency-Key\", KEY)";
    private static final Set<String> CHANGING = Set.of("post", "patch");

    private static final Pattern JAVA_HTTP =
            Pattern.compile("java\\.net\\.http\\.HttpClient\\.send(Async)?");
    private static final Pattern OK_HTTP = Pattern.compile("okhttp3\\.Call\\.(execute|enqueue)");
    private static final Pattern APACHE =
            Pattern.compile("org\\.apache\\.(http|hc)\\..*Client\\w*\\.execute(Open)?");
    private static final Pattern REST_TEMPLATE =
            Pattern.compile(
                    "org\\.springframework\\.web\\.client\\.Rest(Template|Operations)"
                            + "\\.((post|patch)For\\w+|exchange)");
    private static final Pattern REST_CLIENT =
            Pattern.compile(
                    "org\\.springframework\\.web\\.(client\\.RestClient|reactive\\.function\\.client"
                            + "\\.WebClient)\\..*\\.(retrieve|exchange\\w*)");
    private static final Pattern JAX_RS =
            Pattern.compile(
                    "(jakarta|javax)\\.ws\\.rs\\.client\\.(SyncInvoker|Invocation\\.Builder)\\.(post|method)");
    private static final Pattern STRIPE =
            Pattern.compile("com\\.stripe\\.(model|service)\\..*\\.create");
    private static final Pattern RESEND =
            Pattern.compile(
                    "com\\.resend\\.services\\.(emails\\.Emails|batch\\.Batch)\\.(send|create)");
    private static final Pattern SENDS_MAIL =
            Pattern.compile(
                    "(jakarta|javax)\\.mail\\.Transport\\.send(Message)?"
                            + "|org\\.springframework\\.mail\\..*MailSender\\.send"
                            + "|software\\.amazon\\.awssdk\\.services\\.ses(v2)?\\..*Client"
                            + "\\.send\\w*Email");
    private static final Pattern SENDS_MESSAGE =
            Pattern.compile(
                    "com\\.twilio\\.rest\\..*\\.(Call|Message)Creator\\.create\\w*"
                            + "|com\\.slack\\.api\\.methods\\.(Async)?MethodsClient\\.chatPostMessage");

    private final Project project;
    private final Program program;

    Services(Project project) {
        this.project = project;
        program = project.program();
    }

    /** The service that a call is for, or {@code null}. */
    Service of(Tree call, Scope around) {
        ExecutableElement method =
                call instanceof MethodInvocationTree ? program.method(call) : null;
        String name = method == null ? "" : nameOf(call, method);
        Value first = Value.of(Syntax.argument(call, 0), around);
        Value owner = Value.of(Syntax.receiver(call), around);
        if (JAVA_HTTP.matcher(name).matches()) {
            return request(first, HEADER + " in the builder of the request");
        }
        if (OK_HTTP.matcher(name).matches()) {
            return request(owner, HEADER + " in the builder of the request");
        }
        if (APACHE.matcher(name).matches()) {
            // "execute(request)" and "execute(host, request)"
            Value second = Value.of(Syntax.argument(call, 1), around);
            String takes = "request.setHeader(\"Idempotency-Key\", KEY)";
            return request(changes(first, 0) ? first : second, takes);
        }
        if (REST_TEMPLATE.matcher(name).matches()) {
            return restTemplate(call, name, around);
        }
        if (REST_CLIENT.matcher(name).matches()) {
            return request(owner, HEADER + " before the body");
        }
        if (JAX_RS.matcher(name).matches()) {
            boolean isChange = name.endsWith("post") || isChanging(first);
            return isChange ? new Service(HEADER + " before it", true, REQUEST) : null;
        }
        if (STRIPE.matcher(name).matches()) {
            return new Service(
                    "RequestOptions.builder().setIdempotencyKey(KEY).build() as the last argument",
                    false,
                    "makes a second one, because Stripe's library sends a new key with each call");
        }
        if (RESEND.matcher(name).matches()) {
            return new Service(
                    "RequestOptions.builder().setIdempotencyKey(KEY).build() as the last argument",
                    false,
                    MAIL);
        }
        if (SENDS_MAIL.matcher(name).matches()) {
            return new Service(null, false, MAIL);
        }
        return SENDS_MESSAGE.matcher(name).matches() ? new Service(null, false, MESSAGE) : null;
    }

    /** What a call is for. The library of Twilio says what is made only in the type before it. */
    private String nameOf(Tree call, ExecutableElement method) {
        String name = Program.nameOf(method);
        TypeElement owner = program.classOf(Syntax.receiver(call));
        return owner != null && name.startsWith("com.twilio.base.")
                ? owner.getQualifiedName() + "." + method.getSimpleName()
                : name;
    }

    private Service restTemplate(Tree call, String name, Scope around) {
        String takes = "headers.set(\"Idempotency-Key\", KEY) and new HttpEntity<>(body, headers)";
        if (!name.endsWith(".exchange")) {
            return new Service(takes, true, REQUEST);
        }
        for (ExpressionTree argument : Syntax.arguments(call)) {
            Value given = Value.of(argument, around);
            String type = String.valueOf(program.classOf(argument));
            if (type.endsWith(".HttpMethod") && isChanging(given)
                    || type.endsWith(".RequestEntity") && changes(given, 0)) {
                return new Service(takes, true, REQUEST);
            }
        }
        return null;
    }

    private Service request(Value request, String takes) {
        return changes(request, 0) ? new Service(takes, true, REQUEST) : null;
    }

    /**
     * Whether a request is a POST or a PATCH for sure. A second PUT or DELETE leaves everything as
     * the first one did.
     */
    private boolean changes(Value request, int depth) {
        Possible all = depth > Project.MAX_DEPTH ? Possible.UNKNOWN : project.values().of(request);
        return !all.open()
                && !all.values().isEmpty()
                && all.values().stream().allMatch(each -> isChange(each, depth));
    }

    /** Goes back through a chain of calls, to the one that says what kind of request it is. */
    private boolean isChange(Value request, int depth) {
        Tree node = request.tree();
        if (node instanceof NewClassTree made) {
            String type = String.valueOf(program.classOf(made)).toLowerCase(Locale.ROOT);
            return type.endsWith("httppost") || type.endsWith("httppatch");
        }
        ExecutableElement method =
                node instanceof MethodInvocationTree ? program.method(node) : null;
        if (method == null) {
            return false;
        }
        Value first = request.with(Syntax.argument(node, 0));
        Tree owner = Syntax.receiver(node);
        return switch (method.getSimpleName().toString().toLowerCase(Locale.ROOT)) {
            case "post", "patch" -> true;
            case "get", "put", "delete", "head", "options" -> false;
            case "method" -> isChanging(first);
            case "newcall" -> changes(first, depth + 1);
            default -> owner != null && changes(request.with(owner), depth + 1);
        };
    }

    /** Whether a value is {@code "POST"} or {@code HttpMethod.PATCH}. */
    private boolean isChanging(Value method) {
        if (method.tree() == null) {
            return false;
        }
        String text = project.texts().one(method);
        String name = text == null ? program.code(method.tree()) : text;
        return CHANGING.contains(
                name.substring(name.lastIndexOf('.') + 1).toLowerCase(Locale.ROOT));
    }
}
