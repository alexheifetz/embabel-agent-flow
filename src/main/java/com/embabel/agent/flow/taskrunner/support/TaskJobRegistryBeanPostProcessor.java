package com.embabel.agent.flow.taskrunner.support;

import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.configuration.JobRegistry;
import org.springframework.batch.core.configuration.support.JobRegistryBeanPostProcessor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.event.EventListener;

/**
 * {@code TaskJobRegistryBeanPostProcessor} provides capability to register Spring Batch Jobs
 * created dynamically from Task DSL Definitions.
 */
@Slf4j
public class TaskJobRegistryBeanPostProcessor extends JobRegistryBeanPostProcessor {
    
    @Autowired 
    private JobRegistry registry;
    
    /**
     * Injection setter for {@link JobRegistry}.
     * 
     * @param jobRegistry the jobConfiguration Registry to set
     */
    @Override
    public void setJobRegistry(JobRegistry jobRegistry) {
        super.setJobRegistry(jobRegistry);
        this.registry = jobRegistry;
    }
    
    @EventListener
    public void onTaskJobCreate(TaskJobCreateEvent event) {
        if (registry.getJobNames().contains(event.getJob().getName())) {
            log.debug(
                    "Job Name [{}] already exists in the Job Registry. Skipping Registration",
                    event.getJob().getName());
        } else {
            log.debug("Adding Job Name [{}] to the Job Registry", event.getJob().getName());
            this.postProcessAfterInitialization(event.getJob(), "NOBEAN");
        }
    }
}
