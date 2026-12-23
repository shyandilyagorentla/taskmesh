package com.taskmesh.worker;

import com.taskmesh.worker.config.WorkerProperties;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

@SpringBootApplication
@EnableConfigurationProperties(WorkerProperties.class)
public class TaskMeshWorkerApplication {

    public static void main(String[] args) {
        SpringApplication.run(TaskMeshWorkerApplication.class, args);
    }
}
