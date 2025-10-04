package com.embabel.agent.flow.taskrunner;

import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.ExitStatus;
import org.springframework.batch.core.StepExecution;
import org.springframework.batch.core.listener.StepExecutionListenerSupport;

/**
 * Listener for the TaskLauncherTasklet that waits for the task to complete and sets the appropriate
 * result for this step based on the launched task exit status.
 */
@Slf4j
public class NullStepExecutionListener extends StepExecutionListenerSupport {
    
    public NullStepExecutionListener() {
    }
    
    /**
     * Called after the step execution completes.
     * 
     * @param stepExecution the step execution
     * @return the exit status
     */
    @Override
    public ExitStatus afterStep(StepExecution stepExecution) {
        ExitStatus result = ExitStatus.COMPLETED;
        log.info(
            "AfterStep processing complete for step [{}], exitStatus = [{}]",
            stepExecution.getStepName(),
            stepExecution.getExitStatus());
        return result;
    }
}
