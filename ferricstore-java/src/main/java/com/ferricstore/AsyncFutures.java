package com.ferricstore;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

final class AsyncFutures {
    private AsyncFutures() {}

    static <T> T await(CompletableFuture<T> future, String interruptedMessage) {
        return await(future, error -> new FerricStoreException(interruptedMessage, error));
    }

    static <T> T await(
            CompletableFuture<T> future,
            Function<? super InterruptedException, ? extends RuntimeException> interruptedFailure) {
        try {
            return future.get();
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            future.cancel(false);
            throw interruptedFailure.apply(error);
        } catch (ExecutionException error) {
            throw runtimeFailure(unwrap(error));
        }
    }

    static <T> CompletableFuture<T> failed(Throwable error) {
        return CompletableFuture.failedFuture(unwrap(error));
    }

    // A value the supplier returns after the result was cancelled goes to
    // discard, so the caller can release it instead of leaking it.
    static <T> CompletableFuture<T> dispatch(
            Executor executor,
            Supplier<? extends T> supplier,
            String operation,
            Consumer<? super T> discard) {
        CompletableFuture<T> result = new CompletableFuture<>();
        Thread submitter = Thread.currentThread();
        AtomicBoolean dispatchReturned = new AtomicBoolean();
        try {
            executor.execute(
                    () -> {
                        if (!dispatchReturned.get() && Thread.currentThread().equals(submitter)) {
                            result.completeExceptionally(
                                    new RejectedExecutionException(
                                            operation + " executor ran application code inline"));
                            return;
                        }
                        if (result.isDone()) {
                            return;
                        }
                        try {
                            T value = supplier.get();
                            if (!result.complete(value)) {
                                discard.accept(value);
                            }
                        } catch (RuntimeException | Error failure) {
                            result.completeExceptionally(failure);
                        }
                    });
        } catch (RuntimeException failure) {
            result.completeExceptionally(failure);
        } finally {
            dispatchReturned.set(true);
        }
        return result;
    }

    static void dispatchCompletion(Executor executor, Runnable completion) {
        Thread submitter = Thread.currentThread();
        AtomicBoolean dispatchReturned = new AtomicBoolean();
        Runnable guarded =
                () -> {
                    if (!dispatchReturned.get() && Thread.currentThread().equals(submitter)) {
                        ForkJoinPool.commonPool().execute(completion);
                    } else {
                        completion.run();
                    }
                };
        try {
            executor.execute(guarded);
        } catch (RuntimeException rejected) {
            ForkJoinPool.commonPool().execute(completion);
        } finally {
            dispatchReturned.set(true);
        }
    }

    static <T> CompletableFuture<List<T>> sequence(
            List<? extends CompletableFuture<? extends T>> futures) {
        CompletableFuture<?>[] all = futures.toArray(CompletableFuture[]::new);
        CompletableFuture<List<T>> result =
                CompletableFuture.allOf(all)
                        .thenApply(
                                ignored ->
                                        futures.stream()
                                                .map(CompletableFuture::join)
                                                .map(value -> (T) value)
                                                .toList());
        result.whenComplete(
                (ignored, failure) -> {
                    if (result.isCancelled()) {
                        futures.forEach(future -> future.cancel(false));
                    }
                });
        return result;
    }

    static void cancelStage(CompletionStage<?> stage) {
        if (stage != null) {
            stage.toCompletableFuture().cancel(false);
        }
    }

    static <S, T> CompletableFuture<T> map(
            CompletableFuture<S> source, Function<? super S, ? extends T> mapper) {
        return map(source, mapper, Function.identity());
    }

    static <S, T> CompletableFuture<T> map(
            CompletableFuture<S> source,
            Function<? super S, ? extends T> mapper,
            Function<? super Throwable, ? extends Throwable> errorMapper) {
        CompletableFuture<T> result = new CompletableFuture<>();
        source.whenComplete(
                (value, failure) -> {
                    if (failure != null) {
                        Throwable unwrapped = unwrap(failure);
                        try {
                            result.completeExceptionally(errorMapper.apply(unwrapped));
                        } catch (RuntimeException error) {
                            result.completeExceptionally(error);
                        }
                        return;
                    }
                    try {
                        result.complete(mapper.apply(value));
                    } catch (RuntimeException error) {
                        result.completeExceptionally(error);
                    }
                });
        result.whenComplete(
                (ignored, failure) -> {
                    if (result.isCancelled()) {
                        source.cancel(false);
                    }
                });
        return result;
    }

    static <S, T> CompletableFuture<T> compose(
            CompletableFuture<S> source,
            Function<? super S, ? extends CompletableFuture<T>> mapper) {
        CompletableFuture<T> result = new CompletableFuture<>();
        AtomicReference<CompletableFuture<T>> next = new AtomicReference<>();
        source.whenComplete(
                (value, failure) -> {
                    if (failure != null) {
                        result.completeExceptionally(unwrap(failure));
                        return;
                    }
                    CompletableFuture<T> mapped;
                    try {
                        mapped = mapper.apply(value);
                    } catch (RuntimeException error) {
                        result.completeExceptionally(error);
                        return;
                    }
                    next.set(mapped);
                    if (result.isCancelled()) {
                        mapped.cancel(false);
                        return;
                    }
                    mapped.whenComplete(
                            (mappedValue, mappedFailure) -> {
                                if (mappedFailure != null) {
                                    result.completeExceptionally(unwrap(mappedFailure));
                                } else {
                                    result.complete(mappedValue);
                                }
                            });
                });
        result.whenComplete(
                (ignored, failure) -> {
                    if (result.isCancelled()) {
                        source.cancel(false);
                        CompletableFuture<T> mapped = next.get();
                        if (mapped != null) {
                            mapped.cancel(false);
                        }
                    }
                });
        return result;
    }

    static Throwable unwrap(Throwable error) {
        Throwable current = error;
        while ((current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private static RuntimeException runtimeFailure(Throwable error) {
        if (error instanceof RuntimeException runtime) {
            return runtime;
        }
        return new FerricStoreException("asynchronous FerricStore request failed", error);
    }
}
