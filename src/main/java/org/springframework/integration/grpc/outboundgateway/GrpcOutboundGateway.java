/*
 * Copyright 2025-present the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.springframework.integration.grpc.outboundgateway;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import com.google.common.util.concurrent.ListenableFuture;
import io.grpc.Channel;
import io.grpc.stub.StreamObserver;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

import org.springframework.beans.BeansException;
import org.springframework.context.ApplicationContext;
import org.springframework.expression.Expression;
import org.springframework.integration.handler.AbstractReplyProducingMessageHandler;
import org.springframework.messaging.Message;

/**
 * Custom Spring Integration Outbound Gateway for gRPC.
 *
 * This component acts as a bridge between Spring Integration messaging and gRPC service calls.
 * It supports both function references and stub-based invocation.
 *
 * <p>For blocking stubs (AbstractBlockingStub), methods are invoked with a single parameter,
 * returning the result directly (blocking).
 * For async stubs (AbstractAsyncStub), supports all gRPC patterns:
 * <ul>
 *   <li>Unary: single request → Flux with single response</li>
 *   <li>Server streaming: single request → Flux with multiple responses</li>
 *   <li>Client streaming: Flux request → Flux with single response</li>
 *   <li>Bidirectional streaming: Flux request → Flux with multiple responses</li>
 * </ul>
 * For future stubs (AbstractFutureStub), methods return a ListenableFuture which is converted
 * to CompletableFuture (non-blocking).
 *
 * @author Glenn Renfro
 */
public class GrpcOutboundGateway extends AbstractReplyProducingMessageHandler {

	private final GrpcDynamicInvoker invoker;

	private final String methodName;

	private final GrpcMethodType methodType;

	private ApplicationContext applicationContext;

	private Expression methodExpression;

	/**
	 * Timeout in seconds for async and future stub calls.
	 * Default is 10 seconds. Can be configured via {@link #setAsyncTimeout(long, TimeUnit)}.
	 */
	private long asyncTimeoutSeconds = 10;

	/**
	 * Creates a new GrpcOutboundGateway with the specified configuration.
	 * @param channel the gRPC channel to use for communication
	 * @param grpcServiceClass the gRPC service class (e.g., SimpleGrpc.class)
	 * @param methodName the name of the gRPC method to invoke
	 * @param methodType the type of invocation (BLOCKING, ASYNC, or FUTURE)
	 */
	public GrpcOutboundGateway(Channel channel, Class<?> grpcServiceClass, String methodName, GrpcMethodType methodType) {
		GrpcMethodResolver resolver = new GrpcMethodResolver();
		resolver.cacheMethodsFromStub(grpcServiceClass);
		this.invoker = new GrpcDynamicInvoker(channel, resolver);
		this.methodName = methodName;
		this.methodType = methodType;
	}

	@Override
	public void setApplicationContext(ApplicationContext applicationContext) throws BeansException {
		this.applicationContext = applicationContext;
	}

	@Override
	protected Object handleRequestMessage(Message<?> requestMessage) {
		Object request = requestMessage.getPayload();

		// Invoke the gRPC method via the function
			if (logger.isDebugEnabled()) {
				logger.debug(String.format("Invoking gRPC function with payload: %s", request));
			}

			Object grpcResponse = switch (this.methodType) {
				case ASYNC -> invokeAsyncStubMethod(request);
				case BLOCKING -> this.invoker.invokeBlocking(this.methodName, request);
				case FUTURE -> invokeFutureStubMethod(request);
			};

			if (logger.isDebugEnabled()) {
				logger.debug(String.format("Received gRPC response: %s", grpcResponse));
			}
			return grpcResponse;

	}

	/**
	 * Invokes an async stub method using the GrpcDynamicInvoker.
	 * Supports:
	 * - Unary/Server-streaming: method(request, responseObserver) - returns Flux of responses
	 * - Client/Bidirectional streaming: method(responseObserver) - returns StreamObserver for requests
	 * @param request the request object (single object or Flux for streaming)
	 * @return Flux&lt;Object&gt; for responses
	 */
	private Object invokeAsyncStubMethod(Object request) {

		// Create a Sinks.Many for emitting response values
		Sinks.Many<Object> responseSink = Sinks.many().unicast().onBackpressureBuffer();

		// Create response observer that emits to the sink with proper error handling
		StreamObserver<Object> responseObserver = new StreamObserver<>() {
			@Override
			public void onNext(Object value) {
				Sinks.EmitResult result = responseSink.tryEmitNext(value);
				if (result.isFailure()) {
					logger.warn("Failed to emit value to sink: " + result);
				}
			}

			@Override
			public void onError(Throwable t) {
				Sinks.EmitResult result = responseSink.tryEmitError(t);
				if (result.isFailure()) {
					logger.error(t, "Failed to emit error to sink: " + result);
				}
			}

			@Override
			public void onCompleted() {
				Sinks.EmitResult result = responseSink.tryEmitComplete();
				if (result.isFailure()) {
					logger.warn("Failed to emit completion to sink: " + result);
				}
			}
		};

		// Check if request is a Flux (indicates client/bidirectional streaming)
		if (request instanceof Flux) {
			// Client or Bidirectional streaming: method(responseObserver) returns StreamObserver<Request>
			@SuppressWarnings("unchecked")
			StreamObserver<Object> requestObserver =
					this.invoker.invokeBiDirectional(this.methodName, responseObserver);

			@SuppressWarnings("unchecked")
			Flux<Object> requestFlux = (Flux<Object>) request;

			// Subscribe to request flux and send items to gRPC with error handling
			requestFlux.subscribe(
					item -> requestObserver.onNext(item),
					error -> {
						requestObserver.onError(error);
						responseObserver.onError(error);
					},
					() -> requestObserver.onCompleted()
			);
		}
		else {
			// Unary or Server-streaming: method(request, responseObserver)
			this.invoker.invoke(this.methodName, request, responseObserver);
		}

		// Return Flux of responses
		return responseSink.asFlux()
				.timeout(java.time.Duration.ofSeconds(this.asyncTimeoutSeconds));
	}

	/**
	 * Invokes a future stub method using reflection with a ListenableFuture,
	 * converting it to CompletableFuture.
	 * @param request the request object
	 * @return the response collected from the future
	 * @throws Exception if invocation fails
	 */
	private Object invokeFutureStubMethod(Object request) {
		// Invoke method to get ListenableFuture from gRPC
		@SuppressWarnings("unchecked")
		ListenableFuture<Object> listenableFuture = this.invoker.invokeFuture(this.methodName, request);

		// Convert ListenableFuture to CompletableFuture
		return  toCompletableFuture(listenableFuture);
	}

	/**
	 * Converts a Guava ListenableFuture to a Java CompletableFuture.
	 * @param listenableFuture the Guava future to convert
	 * @param <T> the result type
	 * @return a CompletableFuture that completes with the same result
	 */
	private static <T> CompletableFuture<T> toCompletableFuture(ListenableFuture<T> listenableFuture) {
		CompletableFuture<T> completableFuture = new CompletableFuture<>();

		listenableFuture.addListener(() -> {
			try {
				completableFuture.complete(listenableFuture.get());
			}
			catch (Exception e) {
				completableFuture.completeExceptionally(e);
			}
		}, Runnable::run);

		return completableFuture;
	}

	/**
	 * Sets the method expression to dynamically determine the method name.
	 * Used when the gateway is created with a stub instead of a function.
	 * @param methodExpression the Spring Expression to evaluate for the method name
	 */
	public void setMethodExpression(Expression methodExpression) {
		this.methodExpression = methodExpression;
	}

	/**
	 * Sets the timeout for async and future gRPC calls.
	 * <p>Default timeout is 10 seconds.
	 * @param timeout the timeout value
	 * @param unit the time unit of the timeout
	 */
	public void setAsyncTimeout(long timeout, TimeUnit unit) {
		this.asyncTimeoutSeconds = unit.toSeconds(timeout);
	}

}

