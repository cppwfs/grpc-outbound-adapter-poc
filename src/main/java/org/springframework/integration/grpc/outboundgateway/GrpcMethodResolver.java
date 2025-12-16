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
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import io.grpc.MethodDescriptor;
import io.grpc.ServiceDescriptor;

/**
 * Resolver for gRPC method descriptors from service classes.
 *
 * @author Glenn Renfro
 */
public class GrpcMethodResolver {

	private final Map<String, MethodDescriptor<?, ?>> methodCache = new ConcurrentHashMap<>();

	/**
	 * One-time reflection to extract all method descriptors from the stub class
	 */
	public void cacheMethodsFromStub(Class<?> grpcServiceClass) {
		try {
			// Get the service descriptor method (e.g., GreeterGrpc.getServiceDescriptor())
			Method getServiceDescriptor = grpcServiceClass.getMethod("getServiceDescriptor");
			ServiceDescriptor serviceDescriptor = (ServiceDescriptor) getServiceDescriptor.invoke(null);

			// Cache all methods - use bare method name (e.g., "SayHello" becomes "sayHello")
			for (MethodDescriptor<?, ?> method : serviceDescriptor.getMethods()) {
				String bareMethodName = method.getBareMethodName();
				// Convert first character to lowercase to match Java method naming
				String javaMethodName = Character.toLowerCase(bareMethodName.charAt(0)) + bareMethodName.substring(1);
				this.methodCache.put(javaMethodName, method);
				// Also cache with the original bare method name for compatibility
				this.methodCache.put(bareMethodName, method);
			}
		}
		catch (Exception e) {
			throw new RuntimeException("Failed to cache gRPC methods", e);
		}
	}

	public MethodDescriptor<?, ?> getMethod(String methodName) {
		return this.methodCache.get(methodName);
	}

}
