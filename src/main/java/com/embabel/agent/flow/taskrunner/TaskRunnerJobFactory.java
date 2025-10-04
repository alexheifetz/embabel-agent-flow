package com.embabel.agent.flow.taskrunner;

import com.embabel.agent.flow.taskrunner.properties.TaskProperties;
import com.embabel.agent.flow.taskrunner.support.TaskJobCreateEvent;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.Map;
import java.util.UUID;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.JobExecutionListener;
import org.springframework.batch.core.Step;
import org.springframework.batch.core.configuration.annotation.JobBuilderFactory;
import org.springframework.batch.core.job.builder.FlowBuilder;
import org.springframework.batch.core.job.builder.FlowJobBuilder;
import org.springframework.batch.core.job.flow.Flow;
import org.springframework.batch.core.launch.support.RunIdIncrementer;
import org.springframework.beans.factory.BeanCreationException;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.cloud.dataflow.core.dsl.FlowNode;
import org.springframework.cloud.dataflow.core.dsl.LabelledTaskNode;
import org.springframework.cloud.dataflow.core.dsl.SplitNode;
import org.springframework.cloud.dataflow.core.dsl.TaskAppNode;
import org.springframework.cloud.dataflow.core.dsl.TaskParser;
import org.springframework.cloud.dataflow.core.dsl.TransitionNode;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.core.task.TaskExecutor;
import org.springframework.util.Assert;

/**
 * Generates a Composed Task Job Flow.
 */
public class TaskRunnerJobFactory implements JobFactory {
    
    private static final String WILD_CARD = "*";
    
    @Autowired 
    private ApplicationContext context;
    
    @Autowired 
    private TaskExecutor taskExecutor;
    
    @Autowired 
    private JobBuilderFactory jobBuilderFactory;
    
    @Autowired 
    private StepBeanFactory stepBeanFactory;
    
    @Autowired 
    private ApplicationEventPublisher eventPublisher;
    
    private final TaskProperties composedTaskProperties;
    
    private FlowBuilder<Flow> flowBuilder;
    
    private Map<String, Integer> taskBeanSuffixes = new HashMap<>();
    
    private Deque<Flow> jobDeque = new LinkedList<>();
    
    private Deque<LabelledTaskNode> visitorDeque;
    
    private Deque<Flow> executionDeque = new LinkedList<>();
    
    private boolean incrementInstanceEnabled;
    
    private int nestedSplits;
    
    public TaskRunnerJobFactory(TaskProperties properties) {
        this.composedTaskProperties = properties;
        this.incrementInstanceEnabled = properties.isIncrementInstanceEnabled();
        this.flowBuilder = new FlowBuilder<>(UUID.randomUUID().toString());
    }
    
    @Override
    @Cacheable("dsl-job-cache")
    public Job getObject(String taskName, String dsl) {
        Assert.hasText(taskName, "Task Name cannot be Null or Empty.");
        try {
            stepBeanFactory.registerBeanDefinitions(dsl);
            
            TaskRunnerVisitor composedRunnerVisitor = new TaskRunnerVisitor();
            TaskParser taskParser = new TaskParser("agent-task-runner", dsl, false, true);
            taskParser.parse().accept(composedRunnerVisitor);
            
            this.visitorDeque = composedRunnerVisitor.getFlow();
            
            FlowJobBuilder builder =
                    this.jobBuilderFactory
                            .get(taskName)
                            .start(this.flowBuilder.start(createFlow()).end())
                            .end();
            
            if (this.incrementInstanceEnabled) {
                builder.incrementer(new RunIdIncrementer());
            }
            
            if (this.context.containsBean("flowJobExecutionListener")) {
                builder.listener(
                        this.context.getBean("flowJobExecutionListener", JobExecutionListener.class));
            }
            
            Job job = builder.build();
            
            // notify listener(s) about creation of this Job.
            eventPublisher.publishEvent(new TaskJobCreateEvent(this, job));
            
            return job;
        } catch (Throwable t) {
            throw new BeanCreationException("Unknown Exception", t);
        }
    }
    
    private Flow createFlow() {
        while (!this.visitorDeque.isEmpty()) {
            if (this.visitorDeque.peek() instanceof TaskAppNode) {
                TaskAppNode taskAppNode = (TaskAppNode) this.visitorDeque.pop();
                if (taskAppNode.hasTransitions()) {
                    handleTransition(this.executionDeque, taskAppNode);
                } else {
                    this.executionDeque.push(getTaskAppFlow(taskAppNode));
                }
            }
            // When end marker of a split is found, process the split
            else if (this.visitorDeque.peek() instanceof SplitNode) {
                Deque<LabelledTaskNode> splitNodeDeque = new LinkedList<>();
                SplitNode splitNode = (SplitNode) this.visitorDeque.pop();
                splitNodeDeque.push(splitNode);
                
                while (!this.visitorDeque.isEmpty() && !this.visitorDeque.peek().equals(splitNode)) {
                    splitNodeDeque.push(this.visitorDeque.pop());
                }
                
                this.nestedSplits = 0;
                splitNodeDeque.push(this.visitorDeque.pop());
                handleSplit(splitNodeDeque, splitNode);
                
                int threadCorePoolSize = this.composedTaskProperties.getSplitThreadCorePoolSize();
                Assert.isTrue(
                        threadCorePoolSize >= this.nestedSplits,
                        "Split thread core pool size "
                                + threadCorePoolSize
                                + " should be equal or greater than the depth of split flows "
                                + this.nestedSplits
                                + ". Try setting the composed task property splitThreadCorePoolSize");
            }
            // When start marker of a DSL flow is found, process it.
            else if (this.visitorDeque.peek() instanceof FlowNode) {
                handleFlow(this.executionDeque);
            }
        }
        
        return this.jobDeque.pop();
    }
    
    private void handleFlow(Deque<Flow> executionDeque) {
        if (!executionDeque.isEmpty()) {
            this.flowBuilder.start(executionDeque.pop());
        }
        
        while (!executionDeque.isEmpty()) {
            this.flowBuilder.next(executionDeque.pop());
        }
        
        this.visitorDeque.pop();
        this.jobDeque.push(this.flowBuilder.end());
    }
    
    private void handleSplit(Deque<LabelledTaskNode> visitorDeque, SplitNode splitNode) {
        this.executionDeque.push(processSplitNode(visitorDeque, splitNode));
    }
    
    private Flow processSplitNode(Deque<LabelledTaskNode> visitorDeque, SplitNode splitNode) {
        this.nestedSplits++;
        Deque<Flow> flows = new LinkedList<>();
        
        // For each node in the split process it as a DSL flow.
        for (LabelledTaskNode taskNode : splitNode.getSeries()) {
            Deque<Flow> resultFlowDeque = new LinkedList<>();
            flows.addAll(processSplitFlow(taskNode, resultFlowDeque));
        }
        
        removeProcessedNodes(visitorDeque, splitNode);
        
        Flow nestedSplitFlow =
                new FlowBuilder.SplitBuilder<>(
                        new FlowBuilder<Flow>("Split" + UUID.randomUUID().toString()), taskExecutor)
                        .add(flows.toArray(new Flow[flows.size()]))
                        .build();
        
        FlowBuilder<Flow> taskAppFlowBuilder = new FlowBuilder<>("Flow" + UUID.randomUUID().toString());
        return taskAppFlowBuilder.start(nestedSplitFlow).end();
    }
    
    private void removeProcessedNodes(Deque<LabelledTaskNode> visitorDeque, SplitNode splitNode) {
        // remove the nodes of the split since it has already been processed
        while (visitorDeque.peek() != null && !visitorDeque.peek().equals(splitNode)) {
            visitorDeque.pop();
        }
        // pop the SplitNode that marks the beginning of the split from the deque
        if (visitorDeque.peek() != null) {
            visitorDeque.pop();
        }
    }
    
    /**
     * Processes each node in split as a DSL Flow.
     * 
     * @param node represents a single node in the split.
     * @param resultFlowDeque the result flow deque
     * @return Deque of Job Flows that was obtained from the Node.
     */
    private Deque<Flow> processSplitFlow(LabelledTaskNode node, Deque<Flow> resultFlowDeque) {
        TaskParser taskParser =
                new TaskParser("split_flow" + UUID.randomUUID().toString(), node.stringify(), false, true);
        TaskRunnerVisitor splitElementVisitor = new TaskRunnerVisitor();
        taskParser.parse().accept(splitElementVisitor);
        
        Deque<LabelledTaskNode> splitElementDeque = splitElementVisitor.getFlow();
        Deque<Flow> elementFlowDeque = new LinkedList<>();
        
        while (!splitElementDeque.isEmpty()) {
            if (splitElementDeque.peek() instanceof TaskAppNode) {
                TaskAppNode taskAppNode = (TaskAppNode) splitElementDeque.pop();
                if (taskAppNode.hasTransitions()) {
                    handleTransition(elementFlowDeque, taskAppNode);
                } else {
                    elementFlowDeque.push(getTaskAppFlow(taskAppNode));
                }
            } else if (splitElementDeque.peek() instanceof FlowNode) {
                resultFlowDeque.push(handleFlowForSegment(elementFlowDeque));
                splitElementDeque.pop();
            } else if (splitElementDeque.peek() instanceof SplitNode) {
                Deque<LabelledTaskNode> splitNodeDeque = new LinkedList<>();
                SplitNode splitNode = (SplitNode) splitElementDeque.pop();
                splitNodeDeque.push(splitNode);
                
                while (!splitElementDeque.isEmpty() && !splitElementDeque.peek().equals(splitNode)) {
                    splitNodeDeque.push(splitElementDeque.pop());
                }
                
                splitNodeDeque.push(splitElementDeque.pop());
                elementFlowDeque.push(processSplitNode(splitNodeDeque, splitNode));
            }
        }
        
        return resultFlowDeque;
    }
    
    private Flow handleFlowForSegment(Deque<Flow> resultFlowDeque) {
        FlowBuilder<Flow> localTaskAppFlowBuilder =
                new FlowBuilder<>("Flow" + UUID.randomUUID().toString());
        
        if (!resultFlowDeque.isEmpty()) {
            localTaskAppFlowBuilder.start(resultFlowDeque.pop());
        }
        
        while (!resultFlowDeque.isEmpty()) {
            localTaskAppFlowBuilder.next(resultFlowDeque.pop());
        }
        
        return localTaskAppFlowBuilder.end();
    }
    
    private void handleTransition(Deque<Flow> resultFlowDeque, TaskAppNode taskAppNode) {
        String beanName = getBeanName(taskAppNode);
        Step currentStep = this.context.getBean(beanName, Step.class);
        
        FlowBuilder<Flow> builder = new FlowBuilder<Flow>(beanName).from(currentStep);
        boolean wildCardPresent = false;
        
        for (TransitionNode transitionNode : taskAppNode.getTransitions()) {
            String transitionBeanName = getBeanName(transitionNode);
            wildCardPresent = transitionNode.getStatusToCheck().equals(WILD_CARD);
            Step transitionStep = this.context.getBean(transitionBeanName, Step.class);
            builder.on(transitionNode.getStatusToCheck()).to(transitionStep).from(currentStep);
        }
        
        if (wildCardPresent && !resultFlowDeque.isEmpty()) {
            throw new IllegalStateException("Invalid flow following * specifier.");
        } else {
            // if there are nodes in the execution Deque. Make sure that
            // they are processed as a target of the wildcard instead of the
            // whole transition.
            if (!resultFlowDeque.isEmpty()) {
                builder.on(WILD_CARD).to(handleFlowForSegment(resultFlowDeque)).from(currentStep);
            }
        }
        
        resultFlowDeque.push(builder.end());
    }
    
    private String getBeanName(TransitionNode transition) {
        if (transition.getTargetLabel() != null) {
            return transition.getTargetLabel();
        }
        return getBeanName(transition.getTargetApp());
    }
    
    private String getBeanName(TaskAppNode taskApp) {
        if (taskApp.getLabel() != null) {
            return taskApp.getLabel().stringValue();
        }
        
        String taskName = taskApp.getName();
        if (taskName.contains("->")) {
            taskName = taskName.substring(taskName.indexOf("->") + 2);
        }
        
        return getBeanName(taskName);
    }
    
    private String getBeanName(String taskName) {
        int taskSuffix = 0;
        if (this.taskBeanSuffixes.containsKey(taskName)) {
            taskSuffix = this.taskBeanSuffixes.get(taskName);
        }
        
        String result = String.format("%s_%s", taskName, taskSuffix++);
        this.taskBeanSuffixes.put(taskName, taskSuffix);
        return result;
    }
    
    private Flow getTaskAppFlow(TaskAppNode taskApp) {
        String beanName = getBeanName(taskApp);
        Step currentStep = this.context.getBean(beanName, Step.class);
        return new FlowBuilder<Flow>(beanName).from(currentStep).end();
    }
}
