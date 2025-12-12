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
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.MoreExecutors;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.AbstractAsyncStub;
import io.grpc.stub.AbstractBlockingStub;
import io.grpc.stub.AbstractFutureStub;
import io.grpc.stub.AbstractStub;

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
 * <p>For blocking stubs (AbstractBlockingStub), methods are invoked with a single parameter.
 * For async stubs (AbstractAsyncStub), methods are invoked with a request parameter and a
 * StreamObserver, collecting all responses until onCompleted() is called.
 * For future stubs (AbstractFutureStub), methods return a ListenableFuture which is resolved
 * with a callback and timeout handling.
 *
 * @author Glenn Renfro
 */
public class GrpcClientOutboundGateway extends AbstractReplyProducingMessageHandler {

	private Function<Object, Object> grpcFunction;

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
	 * Creates a new GrpcClientOutboundGateway with the provided gRPC function.
	 * @param <REQ> the gRPC request type
	 * @param <RESP> the gRPC response type
	 * @param grpcFunction the function that invokes the gRPC method (e.g., stub::sayHello)
	 */
	@SuppressWarnings("unchecked")
	public <REQ, RESP> GrpcClientOutboundGateway(Function<REQ, RESP> grpcFunction) {
		Assert.notNull(grpcFunction, "grpcFunction must not be null");
		this.grpcFunction = (Function<Object, Object>) grpcFunction;
	}

	/**
	 * Creates a new GrpcClientOutboundGateway with the provided gRPC stub.
	 * The method name must be set via {@link #setMethodName(String)} or {@link #setMethodExpression(Expression)}.
	 * @param stub the gRPC stub instance
	 */
	public GrpcClientOutboundGateway(AbstractStub<?> stub) {
		this.abstractStub = stub;
	}

	@Override
	public void setApplicationContext(ApplicationContext applicationContext) throws BeansException {
		this.applicationContext = applicationContext;
	}

	@Override
	protected void doInit() {
		super.doInit();

		if (this.grpcFunction == null) {
			Assert.state(this.abstractStub != null,
					"Either grpcFunction or abstractStub must be provided");
			this.methodName = resolveMethodName();
			if (this.methodName != null) {
				if (this.abstractStub instanceof AbstractBlockingStub) {
					this.methodInvokingMessageProcessor = new MethodInvokingMessageProcessor<>(this.abstractStub, this.methodName);
					Assert.state(this.applicationContext != null, "applicationContext must not be null");
					this.methodInvokingMessageProcessor.setBeanFactory(this.applicationContext);
				}
				else if (this.abstractStub instanceof AbstractAsyncStub) {
					this.asyncStubMethod = getTargetMethod();;
				}
				else if (this.abstractStub instanceof AbstractFutureStub) {
					this.futureStubMethod = getFutureStubMethod();
				}
			}
			else {
				throw new IllegalStateException("methodName, methodExpression, or grpcFunction must be set");
			}
		}
		else {
			logger.info("Initialized GrpcClientOutboundGateway with function: " + this.grpcFunction);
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

	private Method getTargetMethod() {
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

			Object grpcResponse = null;
			if (this.grpcFunction != null) {
				grpcResponse = this.grpcFunction.apply(request);
			}
			else if (this.abstractStub != null) {
				if (this.abstractStub instanceof AbstractAsyncStub) {
					grpcResponse = invokeAsyncStubMethod(request);
				}
				else if (this.abstractStub instanceof AbstractBlockingStub) {
					grpcResponse = this.methodInvokingMessageProcessor.processMessage(MessageBuilder.withPayload(request).build());
				}
				else if (this.abstractStub instanceof AbstractFutureStub) {
					grpcResponse = invokeFutureStubMethod(request);
				}
				else {
					throw new MessageHandlingException(requestMessage,
							"Failed to invoke gRPC method because the grpcFunction or method for the stub provided " +
									"is not supported by the implementation");
				}
			}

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
	 * @param request the request object
	 * @return the response(s) collected from the StreamObserver
	 * @throws Exception if invocation fails
	 */
	private Object invokeAsyncStubMethod(Object request) throws Exception {
		Assert.state(this.asyncStubMethod != null, "asyncStubMethod must be initialized");
		// Create observer and invoke
		CollectingStreamObserver<Object> observer = new CollectingStreamObserver<>();
		this.asyncStubMethod.invoke(this.abstractStub, request, observer);

		// Wait for completion with configured timeout
		List<Object> responses = observer.awaitCompletion(this.asyncTimeoutSeconds, TimeUnit.SECONDS);

		// Return single response or list based on count
		if (responses.isEmpty()) {
			return null;
		}
		else if (responses.size() == 1) {
			return responses.get(0);
		}
		else {
			return responses;
		}
	}

	/**
	 * Invokes a future stub method using reflection with a ListenableFuture.
	 * @param request the request object
	 * @return the response collected from the future
	 * @throws Exception if invocation fails
	 */
	private Object invokeFutureStubMethod(Object request) throws Exception {
		Assert.state(this.futureStubMethod != null, "futureStubMethod must be initialized");
		// Invoke method to get ListenableFuture
		@SuppressWarnings("unchecked")
		ListenableFuture<Object> future = (ListenableFuture<Object>)
				this.futureStubMethod.invoke(this.abstractStub, request);

		// Create callback collector
		FutureResultCollector<Object> collector = new FutureResultCollector<>();

		// Add callback
		Futures.addCallback(future, collector, MoreExecutors.directExecutor());

		// Wait for completion with timeout
		return collector.awaitCompletion(this.asyncTimeoutSeconds, TimeUnit.SECONDS);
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

	/**
	 * Inner class to collect responses from async gRPC calls via {@link io.grpc.stub.StreamObserver}.
	 * @param <T> the response type
	 */
	private static final class CollectingStreamObserver<T> implements io.grpc.stub.StreamObserver<T> {

		private final List<T> responses = new CopyOnWriteArrayList<>();

		private final CountDownLatch latch = new CountDownLatch(1);

		private final AtomicReference<Throwable> error = new AtomicReference<>();

		@Override
		public void onNext(T value) {
			this.responses.add(value);
		}

		@Override
		public void onError(Throwable t) {
			this.error.set(t);
			this.latch.countDown();
		}

		@Override
		public void onCompleted() {
			this.latch.countDown();
		}

		/**
		 * Waits for the async call to complete and returns collected responses.
		 * @param timeout the maximum time to wait
		 * @param unit the time unit of the timeout argument
		 * @return the list of collected responses
		 * @throws TimeoutException if the gRPC call times out
		 */
		public List<T> awaitCompletion(long timeout, TimeUnit unit) throws TimeoutException {
			try {
				boolean completed = this.latch.await(timeout, unit);
				if (!completed) {
					throw new TimeoutException("gRPC call timed out after " + timeout + " " + unit);
				}
			}
			catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				throw new RuntimeException("gRPC call interrupted", e);
			}
			if (this.error.get() != null) {
				Throwable t = this.error.get();
				if (t instanceof StatusRuntimeException) {
					throw (StatusRuntimeException) t;
				}
				throw new RuntimeException("gRPC call failed", t);
			}
			return this.responses;
		}

	}

	/**
	 * Inner class to collect result from future gRPC calls via {@link FutureCallback}.
	 * @param <T> the response type
	 */
	private static final class FutureResultCollector<T> implements FutureCallback<T> {

		private final CountDownLatch latch = new CountDownLatch(1);

		private final AtomicReference<T> result = new AtomicReference<>();

		private final AtomicReference<Throwable> error = new AtomicReference<>();

		@Override
		public void onSuccess(T result) {
			this.result.set(result);
			this.latch.countDown();
		}

		@Override
		public void onFailure(Throwable t) {
			this.error.set(t);
			this.latch.countDown();
		}

		/**
		 * Waits for the future call to complete and returns the result.
		 * @param timeout the maximum time to wait
		 * @param unit the time unit of the timeout argument
		 * @return the result from the future
		 * @throws TimeoutException if the gRPC call times out
		 */
		public T awaitCompletion(long timeout, TimeUnit unit) throws TimeoutException {
			try {
				boolean completed = this.latch.await(timeout, unit);
				if (!completed) {
					throw new TimeoutException("gRPC future call timed out after " + timeout + " " + unit);
				}
			}
			catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				throw new RuntimeException("gRPC future call interrupted", e);
			}
			if (this.error.get() != null) {
				Throwable t = this.error.get();
				if (t instanceof StatusRuntimeException) {
					throw (StatusRuntimeException) t;
				}
				throw new RuntimeException("gRPC future call failed", t);
			}
			return this.result.get();
		}

	}

}

