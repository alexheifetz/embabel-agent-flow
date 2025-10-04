package com.embabel.agent.flow.taskrunner;

import com.embabel.agent.flow.taskrunner.properties.TaskProperties;
import javax.persistence.EntityManagerFactory;
import javax.sql.DataSource;
import org.springframework.batch.core.configuration.annotation.BatchConfigurer;
import org.springframework.batch.core.configuration.annotation.EnableBatchProcessing;
import org.springframework.batch.core.repository.ExecutionContextSerializer;
import org.springframework.batch.core.repository.dao.Jackson2ExecutionContextStringSerializer;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.boot.autoconfigure.batch.BatchProperties;
import org.springframework.boot.autoconfigure.transaction.TransactionManagerCustomizers;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.cloud.sleuth.instrument.async.LazyTraceThreadPoolTaskExecutor;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Scope;
import org.springframework.core.task.TaskExecutor;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

/**
 * Configures the Job that will execute the Composed Task Execution.
 */
@EnableBatchProcessing
@EnableConfigurationProperties(TaskProperties.class)
@Configuration
public class TaskRunnerConfiguration {
    
    @Bean
    @Scope("prototype")
    public JobFactory composedTaskJob(TaskProperties properties) {
        return new TaskRunnerJobFactory(properties);
    }
    
    @Bean
    @Scope("prototype")
    public StepBeanFactory stepBeanFactory() {
        return new StepBeanFactory();
    }
    
    @Bean
    public TaskExecutor taskExecutor(BeanFactory beanFactory, TaskProperties properties) {
        ThreadPoolTaskExecutor taskExecutor = new ThreadPoolTaskExecutor();
        taskExecutor.setCorePoolSize(properties.getSplitThreadCorePoolSize());
        taskExecutor.setMaxPoolSize(properties.getSplitThreadMaxPoolSize());
        taskExecutor.setKeepAliveSeconds(properties.getSplitThreadKeepAliveSeconds());
        taskExecutor.setAllowCoreThreadTimeOut(properties.isSplitThreadAllowCoreThreadTimeout());
        taskExecutor.setQueueCapacity(properties.getSplitThreadQueueCapacity());
        taskExecutor.setWaitForTasksToCompleteOnShutdown(
                properties.isSplitThreadWaitForTasksToCompleteOnShutdown());
        return new LazyTraceThreadPoolTaskExecutor(beanFactory, taskExecutor);
    }
    
    @Bean
    public ExecutionContextSerializer contextSerializer() {
        return new Jackson2ExecutionContextStringSerializer(
                "com.embabel.agent.flow.model.Task",
                "com.embabel.agent.flow.model.Tuple",
                "com.embabel.agent.flow.model.Action",
                "com.embabel.agent.common.dto.Properties",
                "com.embabel.agent.flow.model.shout.Shout",
                "com.embabel.agent.flow.model.shout.Condition",
                "com.embabel.agent.flow.model.shout.TimeCondition",
                "com.embabel.agent.flow.model.shout.Action",
                "com.embabel.agent.flow.command.CommandContext",
                "com.embabel.agent.flow.model.ActionWrapper");
    }
    
    @Bean
    public BatchConfigurer getComposedBatchConfigurer(
            BatchProperties properties,
            DataSource dataSource,
            TransactionManagerCustomizers transactionManagerCustomizers,
            EntityManagerFactory entityManagerFactory) {
        return new TaskBatchConfigurer(
                properties, dataSource, transactionManagerCustomizers, entityManagerFactory);
    }
}
