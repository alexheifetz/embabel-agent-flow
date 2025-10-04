package com.embabel.agent.flow.taskrunner;

import org.springframework.batch.core.Job;

/**
 * Factory interface for creating Job instances from task definitions.
 */
public interface JobFactory {
    
    /**
     * Creates a Job instance from the given task name and DSL.
     * 
     * @param taskName the name of the task
     * @param dsl the DSL definition
     * @return the created Job
     * @throws Exception if job creation fails
     */
    Job getObject(String taskName, String dsl) throws Exception;
}
