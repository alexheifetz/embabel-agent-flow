package com.embabel.agent.flow.taskrunner.support;

import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Collections;
import lombok.SneakyThrows;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.configuration.JobRegistry;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;

@SpringJUnitConfig
class TaskJobRegistryBeanPostProcessorTest {
    
    @Mock 
    private Job job;
    
    @Mock 
    private JobRegistry jobRegistry;
    
    @Test
    @SneakyThrows
    void testOnApplicationEvent() {
        TaskJobRegistryBeanPostProcessor postProcessor = new TaskJobRegistryBeanPostProcessor();
        when(job.getName()).thenReturn("AGENT.JOB.1");
        postProcessor.setJobRegistry(jobRegistry);
        postProcessor.onTaskJobCreate(new TaskJobCreateEvent(this, job));
        
        when(jobRegistry.getJobNames()).thenReturn(Collections.singleton("AGENT.JOB.1"));
        postProcessor.onTaskJobCreate(new TaskJobCreateEvent(this, job));
        postProcessor.onTaskJobCreate(new TaskJobCreateEvent(this, job));
        
        verify(jobRegistry, times(1)).register(Mockito.any());
    }
}
