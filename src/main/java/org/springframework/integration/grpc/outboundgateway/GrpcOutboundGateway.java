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

import java.lang.reflect.Method;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import com.google.common.util.concurrent.ListenableFuture;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.AbstractAsyncStub;
import io.grpc.stub.AbstractBlockingStub;
import io.grpc.stub.AbstractFutureStub;
import io.grpc.stub.AbstractStub;
import reactor.core.publisher.Sinks;

import org.springframework.beans.BeansException;
import org.springframework.context.ApplicationContext;
import org.springframework.expression.Expression;
import org.springframework.integration.handler.AbstractReplyProducingMessageHandler;
import org.springframework.integration.handler.MethodInvokingMessageProcessor;
import org.springframework.integration.support.MessageBuilder;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageHandlingException;
import org.springframework.util.Assert;
import org.springframework.util.StringUtils;

/**
 * Custom Spring Integration Outbound Gateway for gRPC.
 *
 * This component acts as a bridge between Spring Integration messaging and gRPC service calls.
 * It supports both function references and stub-based invocation.
 *
 * <p>For blocking stubs (AbstractBlockingStub), methods are invoked with a single parameter,
 * returning the result directly (blocking).
 * For async stubs (AbstractAsyncStub), methods are invoked with a request parameter and a
 * StreamObserver. Returns Flux for all responses (non-blocking). Use .next() for unary calls.
 * For future stubs (AbstractFutureStub), methods return a ListenableFuture which is converted
 * to CompletableFuture (non-blocking).
 *
 * @author Glenn Renfro
 */
public class GrpcOutboundGateway extends AbstractReplyProducingMessageHandler {

	private AbstractStub<?> abstractStub;

	private Method asyncStubMethod;

	private Method futureStubMethod;

	private MethodInvokingMessageProcessor<?> methodInvokingMessageProcessor;

	private String methodName;

	private ApplicationContext applicationContext;

	private Expression methodExpression;

	/**
	 * Timeout in seconds for async and future stub calls.
	 * Default is 10 seconds. Can be configured via {@link #setAsyncTimeout(long, TimeUnit)}.
	 */
	private long asyncTimeoutSeconds = 10;

	/**
	 * Creates a new GrpcOutboundGateway with the provided gRPC stub.
	 * The method name must be set via {@link #setMethodName(String)} or {@link #setMethodExpression(Expression)}.
	 * @param stub the gRPC stub instance
	 */
	public GrpcOutboundGateway(AbstractStub<?> stub) {
		this.abstractStub = stub;
	}

	@Override
	public void setApplicationContext(ApplicationContext applicationContext) throws BeansException {
		this.applicationContext = applicationContext;
	}

	@Override
	protected void doInit() {
		super.doInit();
			Assert.state(this.abstractStub != null,
					"Either grpcFunction or abstractStub must be provided");
			this.methodName = resolveMethodName();
			if (this.methodName != null) {
				switch (this.abstractStub) {
					case AbstractBlockingStub stub -> {
						this.methodInvokingMessageProcessor = new MethodInvokingMessageProcessor<>(this.abstractStub, this.methodName);
						Assert.state(this.applicationContext != null, "applicationContext must not be null");
						this.methodInvokingMessageProcessor.setBeanFactory(this.applicationContext);
					}
					case AbstractAsyncStub stub -> this.asyncStubMethod = getAsyncStubMethod();
					case AbstractFutureStub stub -> this.futureStubMethod = getFutureStubMethod();
					default -> {
						// No-op for other stub types
					}
				}
			}
			else {
				throw new IllegalStateException("methodName, methodExpression, or grpcFunction must be set");
			}
	}

	private Method getFutureStubMethod() {
		Method targetMethod = null;
		for (Method method : this.abstractStub.getClass().getMethods()) {
			if (method.getName().equals(this.methodName)
					&& method.getParameterCount() == 1
					&& ListenableFuture.class.isAssignableFrom(method.getReturnType())) {
				targetMethod = method;
				break;
			}
		}

		if (targetMethod == null) {
			throw new IllegalStateException("Future method " + this.methodName
					+ " returning ListenableFuture not found for stub "
					+ this.abstractStub.getClass().getName());
		}
		return targetMethod;
	}

	private Method getAsyncStubMethod() {
		Method targetMethod = null;
		for (Method method : this.abstractStub.getClass().getMethods()) {
			if (method.getName().equals(this.methodName)
					&& method.getParameterCount() == 2
					&& method.getParameterTypes()[1].equals(io.grpc.stub.StreamObserver.class)) {
				targetMethod = method;
				break;
			}
		}

		if (targetMethod == null) {
			throw new IllegalStateException("Async method " + this.methodName
					+ " with StreamObserver parameter not found for stub "
					+ this.abstractStub.getClass().getName());
		}
		return targetMethod;
	}

	private String resolveMethodName() {
		if (StringUtils.hasText(this.methodName)) {
			return this.methodName;
		}
		if (this.methodExpression != null) {
			return (String) this.methodExpression.getValue();
		}
		return null;
	}

	@Override
	protected Object handleRequestMessage(Message<?> requestMessage) {
		Object request = requestMessage.getPayload();

		// Invoke the gRPC method via the function
		try {
			if (logger.isDebugEnabled()) {
				logger.debug(String.format("Invoking gRPC function with payload: %s", request));
			}

			Object grpcResponse = switch (this.abstractStub) {
				case AbstractAsyncStub stub -> invokeAsyncStubMethod(request);
				case AbstractBlockingStub stub -> this.methodInvokingMessageProcessor.processMessage(
						MessageBuilder.withPayload(request).build());
				case AbstractFutureStub stub -> invokeFutureStubMethod(request);
				default -> throw new MessageHandlingException(requestMessage,
						"Failed to invoke gRPC method because the grpcFunction or method for the stub provided " +
								"is not supported by the implementation");
			};

			if (logger.isDebugEnabled()) {
				logger.debug(String.format("Received gRPC response: %s", grpcResponse));
			}
			return grpcResponse;

		}
		catch (ClassCastException e) {
			throw new MessageHandlingException(requestMessage,
				"Invalid payload type for gRPC method", e);
		}
		catch (StatusRuntimeException grpcException) {
			// Handle gRPC-specific exceptions
			throw new MessageHandlingException(requestMessage,
				String.format("gRPC call failed with status: %s - %s",
					grpcException.getStatus().getCode(),
					grpcException.getStatus().getDescription()),
				grpcException
			);
		}
		catch (Exception e) {
			// Handle other exceptions
			throw new MessageHandlingException(requestMessage,
				"Failed to invoke gRPC method", e);
		}
	}

	/**
	 * Invokes an async stub method using reflection with a StreamObserver.
	 * Returns Flux for all responses (both unary and streaming).
	 * For unary responses, use .next() to get a Mono of the single item.
	 * @param request the request object
	 * @return Flux&lt;Object&gt; containing the response(s)
	 * @throws Exception if invocation fails
	 */
	private Object invokeAsyncStubMethod(Object request) throws Exception {
		Assert.state(this.asyncStubMethod != null, "asyncStubMethod must be initialized");

		// Create a Sinks.Many for emitting multiple values
		Sinks.Many<Object> sink = Sinks.many().unicast().onBackpressureBuffer();

		// Create observer that emits to the sink
		io.grpc.stub.StreamObserver<Object> observer = new io.grpc.stub.StreamObserver<>() {
			@Override
			public void onNext(Object value) {
				sink.tryEmitNext(value);
			}

			@Override
			public void onError(Throwable t) {
				sink.tryEmitError(t);
			}

			@Override
			public void onCompleted() {
				sink.tryEmitComplete();
			}
		};

		// Invoke the async method
		this.asyncStubMethod.invoke(this.abstractStub, request, observer);

		// Return Flux with timeout - non-blocking
		return sink.asFlux()
				.timeout(java.time.Duration.ofSeconds(this.asyncTimeoutSeconds));
	}

	/**
	 * Invokes a future stub method using reflection with a ListenableFuture,
	 * converting it to CompletableFuture.
	 * @param request the request object
	 * @return the response collected from the future
	 * @throws Exception if invocation fails
	 */
	private Object invokeFutureStubMethod(Object request) throws Exception {
		Assert.state(this.futureStubMethod != null, "futureStubMethod must be initialized");

		// Invoke method to get ListenableFuture from gRPC
		@SuppressWarnings("unchecked")
		ListenableFuture<Object> listenableFuture = (ListenableFuture<Object>)
				this.futureStubMethod.invoke(this.abstractStub, request);

		// Convert ListenableFuture to CompletableFuture
		CompletableFuture<Object> completableFuture = toCompletableFuture(listenableFuture);

		// Wait for completion with timeout
//			return completableFuture.get(this.asyncTimeoutSeconds, TimeUnit.SECONDS);
			return completableFuture;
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
	 * Sets the method name to invoke on the gRPC stub.
	 * Used when the gateway is created with a stub instead of a function.
	 * @param methodName the name of the method to invoke
	 */
	public void setMethodName(String methodName) {
		this.methodName = methodName;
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

