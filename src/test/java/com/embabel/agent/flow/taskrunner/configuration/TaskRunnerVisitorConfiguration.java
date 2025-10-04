package com.embabel.agent.flow.taskrunner.configuration;

import com.embabel.agent.flow.taskrunner.TaskRunnerVisitor;
import com.embabel.agent.flow.taskrunner.properties.TaskProperties;
import org.springframework.batch.core.ExitStatus;
import org.springframework.batch.core.Step;
import org.springframework.batch.core.StepContribution;
import org.springframework.batch.core.StepExecution;
import org.springframework.batch.core.StepExecutionListener;
import org.springframework.batch.core.configuration.annotation.EnableBatchProcessing;
import org.springframework.batch.core.configuration.annotation.StepBuilderFactory;
import org.springframework.batch.core.scope.context.ChunkContext;
import org.springframework.batch.core.step.tasklet.Tasklet;
import org.springframework.batch.repeat.RepeatStatus;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.interceptor.DefaultTransactionAttribute;
import org.springframework.transaction.interceptor.TransactionAttribute;

/**
 * Configuration for TaskRunnerVisitor tests.
 */
@Configuration
@EnableBatchProcessing
@EnableConfigurationProperties(TaskProperties.class)
public class TaskRunnerVisitorConfiguration {
    
    @Autowired 
    private StepBuilderFactory steps;
    
    @Bean
    public TaskRunnerVisitor composedRunnerStack() {
        return new TaskRunnerVisitor();
    }
    
    @Bean
    public Step AAA_0() {
        return createTaskletStep("AAA_0");
    }
    
    @Bean
    public Step AAA_1() {
        return createTaskletStep("AAA_1");
    }
    
    @Bean
    public Step AAA_2() {
        return createTaskletStep("AAA_2");
    }
    
    @Bean
    public Step BBB_0() {
        return createTaskletStep("BBB_0");
    }
    
    @Bean
    public Step BBB_1() {
        return createTaskletStep("BBB_1");
    }
    
    @Bean
    public Step CCC_0() {
        return createTaskletStep("CCC_0");
    }
    
    @Bean
    public Step DDD_0() {
        return createTaskletStep("DDD_0");
    }
    
    @Bean
    public Step EEE_0() {
        return createTaskletStep("EEE_0");
    }
    
    @Bean
    public Step FFF_0() {
        return createTaskletStep("FFF_0");
    }
    
    @Bean
    public Step LABELA() {
        return createTaskletStep("LABELA");
    }
    
    @Bean
    public Step failedStep_0() {
        return createTaskletStepWithListener("failedStep_0", failedStepExecutionListener());
    }
    
    @Bean
    public Step successStep() {
        return createTaskletStepWithListener("successStep", successStepExecutionListener());
    }
    
    @Bean
    public StepExecutionListener failedStepExecutionListener() {
        return new StepExecutionListener() {
            @Override
            public void beforeStep(StepExecution stepExecution) {
            }
            
            @Override
            public ExitStatus afterStep(StepExecution stepExecution) {
                return ExitStatus.FAILED;
            }
        };
    }
    
    @Bean
    public StepExecutionListener successStepExecutionListener() {
        return new StepExecutionListener() {
            @Override
            public void beforeStep(StepExecution stepExecution) {
            }
            
            @Override
            public ExitStatus afterStep(StepExecution stepExecution) {
                return ExitStatus.COMPLETED;
            }
        };
    }
    
    private Step createTaskletStepWithListener(
            final String taskName, StepExecutionListener stepExecutionListener) {
        return this.steps
                .get(taskName)
                .tasklet(
                        new Tasklet() {
                            @Override
                            public RepeatStatus execute(
                                    StepContribution contribution, ChunkContext chunkContext)
                                    throws Exception {
                                return RepeatStatus.FINISHED;
                            }
                        })
                .transactionAttribute(getTransactionAttribute())
                .listener(stepExecutionListener)
                .build();
    }
    
    private Step createTaskletStep(final String taskName) {
        return this.steps
                .get(taskName)
                .tasklet(
                        new Tasklet() {
                            @Override
                            public RepeatStatus execute(
                                    StepContribution contribution, ChunkContext chunkContext)
                                    throws Exception {
                                return RepeatStatus.FINISHED;
                            }
                        })
                .transactionAttribute(getTransactionAttribute())
                .build();
    }
    
    /**
     * Using the default transaction attribute for the job will cause the TaskLauncher not to see the
     * latest state in the database but rather what is in its transaction. By setting isolation to
     * READ_COMMITTED The task launcher can see latest state of the db. Since the changes to the task
     * execution are done by the tasks.
     * 
     * @return DefaultTransactionAttribute with isolation set to READ_COMMITTED.
     */
    private TransactionAttribute getTransactionAttribute() {
        DefaultTransactionAttribute defaultTransactionAttribute = new DefaultTransactionAttribute();
        defaultTransactionAttribute.setIsolationLevel(Isolation.READ_COMMITTED.value());
        return defaultTransactionAttribute;
    }
}
