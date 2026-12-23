package com.taskmesh.backend.execution;

import com.taskmesh.common.execution.JobHandlerRegistry;

import org.springframework.beans.factory.annotation.Value;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
public class LocalHandlerExecutionConfiguration {

    @Bean(destroyMethod = "close")
    public LocalHandlerExecutor localHandlerExecutor(
            JobHandlerRegistry registry,

            @Value("${taskmesh.execution.max-concurrent-handlers:2}")
            int maxConcurrentHandlers
    ) {

        return new LocalHandlerExecutor(
                registry,
                maxConcurrentHandlers
        );
    }
}
