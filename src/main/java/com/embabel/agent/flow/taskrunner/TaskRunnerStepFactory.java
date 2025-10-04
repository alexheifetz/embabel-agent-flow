package com.embabel.agent.flow.taskrunner;

import com.embabel.agent.flow.taskrunner.properties.TaskProperties;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.Step;
import org.springframework.batch.core.StepContribution;
import org.springframework.batch.core.StepExecutionListener;
import org.springframework.batch.core.configuration.annotation.StepBuilderFactory;
import org.springframework.batch.core.scope.context.ChunkContext;
import org.springframework.batch.repeat.RepeatStatus;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.FactoryBean;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.interceptor.DefaultTransactionAttribute;
import org.springframework.transaction.interceptor.TransactionAttribute;
import org.springframework.util.Assert;

/**
 * FactoryBean that creates a Spring Batch Step that executes a configured TaskLaunchTasklet.
 */
public class TaskRunnerStepFactory implements FactoryBean<Step> {
    
    private static final Logger log = LoggerFactory.getLogger(TaskRunnerStepFactory.class);
    
    @Autowired 
    private TaskProperties composedTaskProperties;
    
    @Autowired 
    private BeanFactory beanFactory;
    
    @Autowired(required = false)
    private StepExecutionListener taskStepExecutionListener;
    
    private TaskProperties composedTaskPropertiesFromEnv;
    
    private String taskName;
    
    private String taskNameUndecorated;
    
    private Map<String, String> taskSpecificProps = new HashMap<>();
    
    private List<String> arguments = new ArrayList<>();
    
    @Autowired 
    private StepBuilderFactory steps;
    
    public TaskRunnerStepFactory(
            TaskProperties composedTaskPropertiesFromEnv, 
            String taskName, 
            String taskNameUndecorated) {
        Assert.notNull(composedTaskPropertiesFromEnv, "composedTaskProperties must not be null");
        Assert.hasText(taskName, "taskName must not be empty nor null");
        this.composedTaskPropertiesFromEnv = composedTaskPropertiesFromEnv;
        this.taskName = taskName;
        this.taskNameUndecorated = taskNameUndecorated;
    }
    
    public void setTaskSpecificProps(Map<String, String> taskSpecificProps) {
        if (taskSpecificProps != null) {
            this.taskSpecificProps = taskSpecificProps;
        }
    }
    
    public void setArguments(List<String> arguments) {
        if (arguments != null) {
            this.arguments = arguments;
        }
    }
    
    @Override
    public Step getObject() throws Exception {
        AbstractFlowCapableTasklet flowCapableTasklet = null;
        
        if (beanFactory.containsBean("flowCapableTasklet")) {
            flowCapableTasklet =
                    beanFactory.getBean("flowCapableTasklet", AbstractFlowCapableTasklet.class);
            flowCapableTasklet.setTaskProperties(this.composedTaskPropertiesFromEnv);
            flowCapableTasklet.setTaskActionName(this.taskNameUndecorated);
        } else {
            flowCapableTasklet =
                    new AbstractFlowCapableTasklet() {
                        @Override
                        public RepeatStatus execute(StepContribution contribution, ChunkContext chunkContext)
                                throws Exception {
                            log.warn(
                                    "Application Tasklet not Found in the current Application Context. Please check "
                                            + "your configuration and register bean [name=flowCapableTasklet]");
                            return RepeatStatus.FINISHED;
                        }
                    };
        }
        
        List<String> argumentsFromAppProperties = Collections.emptyList();
        List<String> argumentsToUse =
                Stream.concat(this.arguments.stream(), argumentsFromAppProperties.stream())
                        .collect(Collectors.toList());
        
        flowCapableTasklet.setArguments(argumentsToUse);
        
        log.debug(
                "decoded composed-task-app-properties {}",
                composedTaskProperties.getComposedTaskAppProperties());
        
        Map<String, String> propertiesFrom = Collections.emptyMap();
        Map<String, String> propertiesToUse = new HashMap<>();
        propertiesToUse.putAll(this.taskSpecificProps);
        propertiesToUse.putAll(propertiesFrom);
        
        flowCapableTasklet.setProperties(propertiesToUse);
        log.debug("Properties to use {}", propertiesToUse);
        
        String stepName = this.taskName;
        
        return this.steps
                .get(stepName)
                .tasklet(flowCapableTasklet)
                .allowStartIfComplete(false)
                .transactionAttribute(getTransactionAttribute())
                .listener(
                        Objects.nonNull(this.taskStepExecutionListener)
                                ? this.taskStepExecutionListener
                                : new NullStepExecutionListener())
                .build();
    }
    
    /**
     * Using the default transaction attribute for the job will cause the Task Launcher not to see the
     * latest state in the database but rather what is in its transaction. By setting isolation to
     * READ_COMMITTED The task launcher can see latest state of the db. Since the changes to the task
     * execution are done by the tasks.
     * 
     * @return DefaultTransactionAttribute with isolation set to READ_COMMITTED.
     */
    private TransactionAttribute getTransactionAttribute() {
        DefaultTransactionAttribute defaultTransactionAttribute = new DefaultTransactionAttribute();
        defaultTransactionAttribute.setPropagationBehavior(
                TransactionDefinition.PROPAGATION_NOT_SUPPORTED);
        return defaultTransactionAttribute;
    }
    
    @Override
    public Class<?> getObjectType() {
        return Step.class;
    }
    
    @Override
    public boolean isSingleton() {
        return true;
    }
}
