package com.embabel.agent.flow.taskrunner.support;

import com.embabel.agent.flow.taskrunner.properties.TaskProperties;

/**
 * Exception thrown when a task execution exceeds the configured {@link TaskProperties#getMaxWaitTime()}.
 */
public class TaskExecutionTimeOutException extends RuntimeException {
    
    private static final long serialVersionUID = 5956279359234423235L;
    
    public TaskExecutionTimeOutException(String message) {
        super(message);
    }
    
    public TaskExecutionTimeOutException(String message, Throwable cause) {
        super(message, cause);
    }
}
