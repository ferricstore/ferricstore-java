package com.ferricstore;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;

final class HttpIntegrationReleaseContractTest {
    private static final Path REPOSITORY = Path.of("..").toAbsolutePath().normalize();
    private static final String FERRICSTORE2_VERSION = "0.2.18";
    private static final String[] FERRICSTORE2_CHECKSUMS = {
        "1f449163c59319009c25c954e3423054a566e8f7dda78babc8de8909a4e04c8f",
        "086a38b4b6a617616622cc5a0e29df852d7de63277d9c4199b7637f6b612b4f6",
        "8f6d7c9275af33820c7b7114ee5f01e990eb3c36a37e7f568ebf6cd5e53524aa",
        "807edc74bd1a634d4aa0c3ac1ace9e0cff81513aa2ae1108861305c1c7fdbe6c"
    };

    @Test
    void ciReleaseAndDocumentationRequirePinnedRustFerricStore2AndAuthenticatedTlsHttpIntegration()
            throws IOException {
        String ensureScript = repositoryFile("scripts/ensure-ferricstore2.sh");
        assertTrue(ensureScript.contains(FERRICSTORE2_VERSION));
        assertTrue(ensureScript.contains("FERRICSTORE_BINARY"));
        for (String checksum : FERRICSTORE2_CHECKSUMS) {
            assertTrue(
                    ensureScript.contains(checksum),
                    () -> "ensure-ferricstore2.sh is missing pinned SHA-256 " + checksum);
        }

        String nativeRunner = repositoryFile("scripts/run-native-integration.sh");
        assertNoLegacyContainerImages(nativeRunner);
        for (String required :
                new String[] {
                    "scripts/ensure-ferricstore2.sh",
                    "FerricStoreIntegrationTest",
                    "FerricStoreRewindReasonIntegrationTest",
                    "FerricStoreFlowArgumentsIntegrationTest",
                    "FerricStoreConcurrencyIntegrationTest",
                    "DurableStepRecoveryIntegrationTest",
                    "BigPayloadIntegrationTest",
                    "ClaimPreferenceIntegrationTest",
                    "WorkerHeartbeatIntegrationTest",
                    "FlowArchiveIntegrationTest",
                    "FlowPushAndCompactCodecsIntegrationTest",
                    "FlowReleaseIntegrationTest",
                    "TemporaryLoginIntegrationTest",
                    "WorkerIntegrationTest",
                    "FanoutExampleIntegrationTest",
                    "LargePayloadsExampleIntegrationTest",
                    "DocumentationProgramsTest"
                }) {
            assertTrue(
                    nativeRunner.contains(required), () -> "native runner is missing " + required);
        }

        String runner = repositoryFile("scripts/run-http-integration.sh");
        String matrixRunner = repositoryFile("scripts/run-http-integration-matrix.sh");
        assertNoLegacyContainerImages(runner);
        for (String required :
                new String[] {
                    "scripts/ensure-ferricstore2.sh",
                    "--http-tls-enabled true",
                    "--http-auth-cache-enabled true",
                    "FERRICSTORE_USERNAME",
                    "FERRICSTORE_PASSWORD",
                    "FERRICSTORE_CA_FILE",
                    "chmod 700",
                    "chmod 600",
                    "rm -f \"$tls_dir/ca.key\"",
                    "sdk-http-denied",
                    "FLOW.CREATE",
                    "noperm",
                    "unauthenticated HTTP request returned",
                    "FerricStoreIntegrationTest",
                    "FerricStoreRewindReasonIntegrationTest",
                    "FerricStoreFlowArgumentsIntegrationTest",
                    "FerricStoreConcurrencyIntegrationTest",
                    "DurableStepRecoveryIntegrationTest",
                    "BigPayloadIntegrationTest",
                    "ClaimPreferenceIntegrationTest",
                    "WorkerHeartbeatIntegrationTest",
                    "FlowArchiveIntegrationTest",
                    "FlowReleaseIntegrationTest",
                    "TemporaryLoginIntegrationTest",
                    "WorkerIntegrationTest"
                }) {
            assertTrue(runner.contains(required), () -> "http runner is missing " + required);
        }
        assertTrue(matrixRunner.contains("for format in json msgpack"));
        assertTrue(matrixRunner.contains("FERRICSTORE_HTTP_VERSION=\"h1\""));
        assertFalse(matrixRunner.contains("h2"));

        for (String workflow :
                new String[] {".github/workflows/test.yml", ".github/workflows/release.yml"}) {
            String contents = repositoryFile(workflow);
            assertTrue(contents.contains("scripts/run-native-integration.sh"));
            assertTrue(contents.contains("scripts/run-http-integration-matrix.sh"));
            assertNoLegacyContainerImages(contents);
            assertFalse(contents.contains("docker compose"));
        }

        assertFalse(
                Files.exists(REPOSITORY.resolve("docker-compose.yml")),
                "legacy Elixir docker-compose.yml must be removed");

        String development = repositoryFile("docs/development.md");
        assertTrue(development.contains("run-native-integration.sh"));
        assertTrue(development.contains("run-http-integration.sh"));
        assertTrue(development.contains("FERRICSTORE_CA_FILE"));
        assertTrue(development.contains("ferricstore2"));
        assertNoLegacyContainerImages(development);
    }

    @Test
    void releaseValidationKeepsRepositoryWritePermissionAtThePublishBoundary() throws IOException {
        String release = repositoryFile(".github/workflows/release.yml");
        assertTrue(release.contains("permissions:\n  contents: read"));
        assertTrue(
                release.contains(
                        "maven-central:\n"
                                + "    name: publish maven central\n"
                                + "    needs: validate\n"
                                + "    permissions:\n"
                                + "      contents: write"));
    }

    @Test
    void liveTcpAndHttpIntegrationsRunOnJava17AndJava21() throws IOException {
        String workflow = repositoryFile(".github/workflows/test.yml");
        String tcpIntegration = job(workflow, "  integration:\n", "  http-integration:\n");
        String httpIntegration = job(workflow, "  http-integration:\n", null);

        for (String integration : new String[] {tcpIntegration, httpIntegration}) {
            assertTrue(integration.contains("java-version: [17, 21]"));
            assertTrue(integration.contains("java-version: ${{ matrix.java-version }}"));
            assertTrue(integration.contains("integration java-${{ matrix.java-version }}"));
        }

        String mise = repositoryFile("mise.toml");
        for (String task :
                new String[] {
                    "[tasks.\"integration:java17\"]",
                    "[tasks.\"integration:java21\"]",
                    "[tasks.\"integration:http:java17\"]",
                    "[tasks.\"integration:http:java21\"]"
                }) {
            assertTrue(mise.contains(task), () -> "mise is missing " + task);
        }
        assertTrue(mise.contains("FERRICSTORE_CANDIDATE_BINARY"));
        assertFalse(mise.contains("docker compose"));

        String releaseWorkflow = repositoryFile(".github/workflows/release.yml");
        String releaseValidation = job(releaseWorkflow, "  validate:\n", "  maven-central:\n");
        assertTrue(releaseValidation.contains("java-version: [17, 21]"));
        assertTrue(releaseValidation.contains("java-version: ${{ matrix.java-version }}"));
        assertTrue(
                releaseValidation.contains(
                        "if: matrix.java-version == 17\n        run: mvn -B test"));
        assertTrue(
                releaseValidation.contains(
                        "if: matrix.java-version == 21\n        run: mvn -B -Pquality verify"));
        assertTrue(releaseValidation.contains("scripts/run-native-integration.sh"));
        assertTrue(releaseValidation.contains("scripts/run-http-integration-matrix.sh"));
    }

    @Test
    void defaultBuildDeclaresItsMinimumMavenAndJavaVersions() throws IOException {
        String pom = repositoryFile("pom.xml");
        String defaultBuild = pom.substring(0, pom.indexOf("<profiles>"));

        assertTrue(defaultBuild.contains("<artifactId>maven-enforcer-plugin</artifactId>"));
        assertTrue(defaultBuild.contains("<requireMavenVersion>"));
        assertTrue(defaultBuild.contains("<version>[3.9.0,)</version>"));
        assertTrue(defaultBuild.contains("<requireJavaVersion>"));
        assertTrue(defaultBuild.contains("<version>[17,)</version>"));
    }

    @Test
    void releaseChecksTheTagBeforePublishingAndShipsCurrentApiDocumentation() throws IOException {
        String release = repositoryFile(".github/workflows/release.yml");
        int guard = release.indexOf("scripts/verify-release-tag.sh");
        int deploy = release.indexOf("-am deploy");
        assertTrue(guard >= 0, "release workflow is missing the pre-publish tag guard");
        assertTrue(guard < deploy, "release tag guard must run before Maven Central deploy");

        String apiIndex = repositoryFile("docs/api/index.html");
        assertTrue(apiIndex.contains("0.13.0 API"));
        assertTrue(
                Files.exists(
                        REPOSITORY.resolve("docs/api/com/ferricstore/DurableStepResult.html")));
        assertTrue(Files.exists(REPOSITORY.resolve("docs/api/com/ferricstore/ClaimedFlow.html")));
        assertTrue(
                Files.exists(
                        REPOSITORY.resolve("docs/api/com/ferricstore/AsyncWorkflowHandler.html")));
        assertTrue(
                Files.exists(
                        REPOSITORY.resolve("docs/api/com/ferricstore/WorkerPoolOptions.html")));
        assertTrue(Files.exists(REPOSITORY.resolve("docs/api/com/ferricstore/ArchivedFlow.html")));
    }

    private static void assertNoLegacyContainerImages(String contents) {
        assertFalse(contents.contains("quay.io/ferricstore/ferricstore"));
        assertFalse(contents.contains("ghcr.io/ferricstore/ferricstore"));
    }

    private static String job(String workflow, String startMarker, String endMarker) {
        int start = workflow.indexOf(startMarker);
        assertTrue(start >= 0, () -> "workflow is missing " + startMarker.trim());
        int end = endMarker == null ? workflow.length() : workflow.indexOf(endMarker, start + 1);
        assertTrue(end >= 0, () -> "workflow is missing " + endMarker.trim());
        return workflow.substring(start, end);
    }

    private static String repositoryFile(String path) throws IOException {
        return Files.readString(REPOSITORY.resolve(path));
    }
}
