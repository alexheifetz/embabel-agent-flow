package com.embabel.agent.flow.taskrunner;

import com.embabel.agent.flow.taskrunner.properties.TaskProperties;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.springframework.batch.core.step.tasklet.Tasklet;

/**
 * Abstract base class for flow-capable tasklets.
 */
public abstract class AbstractFlowCapableTasklet implements Tasklet {
    
    protected TaskProperties composedTaskProperties;
    protected Map<String, String> properties;
    protected List<String> arguments;
    protected String taskAction;
    protected Long executionId;
    protected long timeout;
    
    public AbstractFlowCapableTasklet() {
    }
    
    public void setTaskActionName(String taskAction) {
        this.taskAction = taskAction;
    }
    
    public void setTaskProperties(TaskProperties composedTaskProperties) {
        this.composedTaskProperties = composedTaskProperties;
    }
    
    public void setProperties(Map<String, String> properties) {
        if (properties != null) {
            this.properties = properties;
        } else {
            this.properties = new HashMap<>();
        }
    }
    
    public void setArguments(List<String> arguments) {
        if (arguments != null) {
            this.arguments = arguments;
        } else {
            this.arguments = new ArrayList<>();
        }
    }
}
