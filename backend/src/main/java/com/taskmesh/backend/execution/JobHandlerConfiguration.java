package com.taskmesh.backend.execution;

import com.taskmesh.common.execution.JobHandlerRegistry;
import com.taskmesh.common.execution.handler.DefaultJobHandlers;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
public class JobHandlerConfiguration {

    @Bean
    public JobHandlerRegistry jobHandlerRegistry() {

        return DefaultJobHandlers.createRegistry();
    }
}
