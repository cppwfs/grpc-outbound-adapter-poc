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

import com.google.common.util.concurrent.ListenableFuture;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.MethodDescriptor;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.StreamObserver;

/**
 * Dynamic invoker for gRPC methods using MethodDescriptors.
 *
 * @author Glenn Renfro
 */
public class GrpcDynamicInvoker {

	private final Channel channel;

	private final CallOptions callOptions;

	private final GrpcMethodResolver methodResolver;

	public GrpcDynamicInvoker(Channel channel, GrpcMethodResolver methodResolver) {
		this.channel = channel;
		this.callOptions = CallOptions.DEFAULT;
		this.methodResolver = methodResolver;
	}

	@SuppressWarnings("unchecked")
	public <ReqT, RespT> void invoke(String methodName, ReqT request,
			StreamObserver<RespT> responseObserver) {

		MethodDescriptor<ReqT, RespT> method =
				(MethodDescriptor<ReqT, RespT>) this.methodResolver.getMethod(methodName);

		if (method == null) {
			throw new IllegalArgumentException("Unknown method: " + methodName);
		}

		ClientCall<ReqT, RespT> call = this.channel.newCall(method, this.callOptions);

		switch (method.getType()) {
			case UNARY:
				ClientCalls.asyncUnaryCall(call, request, responseObserver);
				break;
			case SERVER_STREAMING:
				ClientCalls.asyncServerStreamingCall(call, request, responseObserver);
				break;
			case CLIENT_STREAMING:
				throw new UnsupportedOperationException("Use streaming API for client streaming");
			case BIDI_STREAMING:
				throw new UnsupportedOperationException("Use streaming API for bidi streaming");
			default:
				throw new IllegalStateException("Unknown method type: " + method.getType());
		}
	}

	@SuppressWarnings("unchecked")
	public <ReqT, RespT> StreamObserver<ReqT> invokeBiDirectional(String methodName,
			StreamObserver<RespT> responseObserver) {

		MethodDescriptor<ReqT, RespT> method =
				(MethodDescriptor<ReqT, RespT>) this.methodResolver.getMethod(methodName);

		if (method == null) {
			throw new IllegalArgumentException("Unknown method: " + methodName);
		}

		ClientCall<ReqT, RespT> call = this.channel.newCall(method, this.callOptions);

		switch (method.getType()) {
			case UNARY:
				throw new UnsupportedOperationException("Use invoke method");
			case SERVER_STREAMING:
				throw new UnsupportedOperationException("Use invoke method");
			case CLIENT_STREAMING:
				return ClientCalls.asyncClientStreamingCall(call, responseObserver);
			case BIDI_STREAMING:
				return ClientCalls.asyncBidiStreamingCall(call, responseObserver);
			default:
				throw new IllegalStateException("Unknown method type: " + method.getType());
		}
	}

	/**
	 * Blocking unary call variant
	 */
	@SuppressWarnings("unchecked")
	public <ReqT, RespT> RespT invokeBlocking(String methodName, ReqT request) {
		MethodDescriptor<ReqT, RespT> method =
				(MethodDescriptor<ReqT, RespT>) this.methodResolver.getMethod(methodName);

		if (method.getType() != MethodDescriptor.MethodType.UNARY) {
			throw new IllegalArgumentException("Blocking call only supports UNARY methods");
		}

		return ClientCalls.blockingUnaryCall(this.channel, method, this.callOptions, request);
	}

	/**
	 * Future-based unary call variant
	 */
	@SuppressWarnings("unchecked")
	public <ReqT, RespT> ListenableFuture<RespT> invokeFuture(String methodName, ReqT request) {
		MethodDescriptor<ReqT, RespT> method =
				(MethodDescriptor<ReqT, RespT>) this.methodResolver.getMethod(methodName);

//		if (method.getType() != MethodDescriptor.MethodType.UNARY) {
//			throw new IllegalArgumentException("Future call only supports UNARY methods");
//		}
		return switch (method.getType()) {
			case UNARY -> ClientCalls.futureUnaryCall(this.channel.newCall(method, this.callOptions), request);
			default -> throw new IllegalArgumentException("Blocking call only supports UNARY methods");
		};
	}

}
