package com.embabel.agent.flow.taskrunner;

import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.JobParameters;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.EmbeddedDataSourceConfiguration;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.junit.jupiter.SpringExtension;
import org.springframework.util.Assert;

@ExtendWith(SpringExtension.class)
@ContextConfiguration(
        classes = {
            EmbeddedDataSourceConfiguration.class,
            TaskRunnerConfiguration.class,
        })
@EnableAutoConfiguration
@TestPropertySource(
        properties = {
            "max-wait-time=1000",
            "increment-instance-enabled=true",
            "spring.batch.jdbc.table-prefix=BATCH_",
            "spring.cloud.task.name=footest"
        })
public class TaskRunnerConfigurationJobIncrementerTests {
    
    @Autowired 
    private JobRepository jobRepository;
    
    @Autowired 
    protected JobFactory jobFactory;
    
    @Test
    @DirtiesContext
    public void testComposedConfigurationWithJobIncrementer() throws Exception {
        this.jobRepository.createJobExecution("Composed Test", new JobParameters());
        Job job = jobFactory.getObject(UUID.randomUUID().toString(), "AAA && BBB && CCC");
        Assert.notNull(job.getJobParametersIncrementer(), "JobParametersIncrementer must not be null.");
    }
}
