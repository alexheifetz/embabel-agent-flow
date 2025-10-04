package com.embabel.agent.flow.taskrunner.support;

import lombok.Getter;
import org.springframework.batch.core.Job;
import org.springframework.context.ApplicationEvent;

/**
 * {@code TaskJobCreateEvent} application context event to signal creation of dynamic Flow
 * Jobs. Existing Spring Batch mechanism will not detect such jobs, unless additional handling is
 * available.
 */
public class TaskJobCreateEvent extends ApplicationEvent {
    
    private static final long serialVersionUID = -6821689448739956937L;
    
    @Getter 
    private Job job;
    
    public TaskJobCreateEvent(Object source, Job job) {
        super(source);
        this.job = job;
    }
}
