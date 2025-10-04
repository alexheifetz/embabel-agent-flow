package com.embabel.agent.flow.taskrunner;

import java.util.Deque;
import java.util.LinkedList;
import lombok.extern.slf4j.Slf4j;
import org.springframework.cloud.dataflow.core.dsl.FlowNode;
import org.springframework.cloud.dataflow.core.dsl.LabelledTaskNode;
import org.springframework.cloud.dataflow.core.dsl.SplitNode;
import org.springframework.cloud.dataflow.core.dsl.TaskAppNode;
import org.springframework.cloud.dataflow.core.dsl.TaskVisitor;

/**
 * Creates a stack of task executions from a composed task DSL.
 */
@Slf4j
public class TaskRunnerVisitor extends TaskVisitor {
    
    private Deque<LabelledTaskNode> flowDeque = new LinkedList<>();
    
    /**
     * Push the flow node on the stack to record the beginning of the flow.
     * 
     * @param flow the flow which represents things to execute in sequence
     * @return false to skip visiting this flow
     */
    public boolean preVisit(FlowNode flow) {
        log.debug("Pre Visit Flow: [{}]", flow);
        this.flowDeque.push(flow);
        return true;
    }
    
    /**
     * Push the split node on the stack to record the beginning of the split.
     * 
     * @param split the information pertaining to the elements contained in the split.
     */
    public void visit(SplitNode split) {
        log.debug("Visit Split: [{}]", split);
        this.flowDeque.push(split);
    }
    
    /**
     * Push the split node on the stack to record the Ending of the split.
     * 
     * @param split the information pertaining to the elements contained in the split.
     */
    public void postVisit(SplitNode split) {
        log.debug("Post Visit Split: [{}]", split);
        this.flowDeque.push(split);
    }
    
    /**
     * Push the task app node on the stack to record the task app.
     * 
     * @param taskApp the information pertaining to the taskAppNode contained in the flow.
     */
    public void visit(TaskAppNode taskApp) {
        log.debug("Visit taskApp: [{}]", taskApp);
        this.flowDeque.push(taskApp);
    }
    
    public Deque<LabelledTaskNode> getFlow() {
        return this.flowDeque;
    }
}
