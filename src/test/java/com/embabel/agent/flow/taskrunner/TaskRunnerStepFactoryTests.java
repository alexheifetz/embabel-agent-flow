package com.embabel.agent.flow.taskrunner;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import com.embabel.agent.flow.taskrunner.properties.TaskProperties;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.batch.core.Step;
import org.springframework.batch.core.StepExecutionListener;
import org.springframework.batch.core.configuration.annotation.StepBuilderFactory;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.junit.jupiter.SpringExtension;
import org.springframework.transaction.PlatformTransactionManager;

@ExtendWith(SpringExtension.class)
@ContextConfiguration(
        classes = {
            com.embabel.agent.flow.taskrunner.TaskRunnerStepFactoryTests.StepFactoryConfiguration
                    .class
        })
public class TaskRunnerStepFactoryTests {
    
    @Autowired 
    TaskRunnerStepFactory stepFactory;
    
    @Test
    public void testStep() throws Exception {
        Step step = stepFactory.getObject();
        assertThat(step.getName()).isEqualTo("scp-nonbasket-npv-cds_01");
        assertThat(step.getStartLimit()).isEqualTo(Integer.MAX_VALUE);
    }
    
    @Configuration
    public static class StepFactoryConfiguration {
        
        @MockBean 
        public StepExecutionListener composedTaskStepExecutionListener;
        
        @Bean
        public TaskProperties composedTaskProperties() {
            return new TaskProperties();
        }
        
        @Bean
        public StepBuilderFactory steps() {
            return new StepBuilderFactory(
                    mock(JobRepository.class), mock(PlatformTransactionManager.class));
        }
        
        @Bean
        public TaskRunnerStepFactory stepFactory() {
            return new TaskRunnerStepFactory(
                    new TaskProperties(), "scp-nonbasket-npv-cds_01", "scp-nonbasket-npv-cds");
        }
    }
}
