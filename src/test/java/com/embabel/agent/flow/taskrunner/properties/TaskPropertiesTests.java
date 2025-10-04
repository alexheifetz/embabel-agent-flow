package com.embabel.agent.flow.taskrunner.properties;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URISyntaxException;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

public class TaskPropertiesTests {
    
    @Test
    public void testGettersAndSetters() throws URISyntaxException {
        TaskProperties properties = new TaskProperties();
        properties.setComposedTaskProperties("aaa");
        properties.setComposedTaskArguments("bbb");
        properties.setIntervalTimeBetweenChecks(12345);
        properties.setMaxWaitTime(6789);
        properties.setGraph("ddd");
        
        assertThat(properties.getComposedTaskProperties()).isEqualTo("aaa");
        assertThat(properties.getComposedTaskArguments()).isEqualTo("bbb");
        assertThat(properties.getIntervalTimeBetweenChecks()).isEqualTo(12345);
        assertThat(properties.getMaxWaitTime()).isEqualTo(6789);
        assertThat(properties.getGraph()).isEqualTo("ddd");
    }
    
    @Test
    public void testThreadDefaults() {
        TaskProperties properties = new TaskProperties();
        assertThat(properties.getSplitThreadCorePoolSize())
                .isEqualTo(TaskProperties.SPLIT_THREAD_CORE_POOL_SIZE_DEFAULT);
        assertThat(properties.getSplitThreadKeepAliveSeconds())
                .isEqualTo(TaskProperties.SPLIT_THREAD_KEEP_ALIVE_SECONDS_DEFAULT);
        assertThat(properties.getSplitThreadMaxPoolSize())
                .isEqualTo(TaskProperties.SPLIT_THREAD_MAX_POOL_SIZE_DEFAULT);
        assertThat(properties.getSplitThreadQueueCapacity())
                .isEqualTo(TaskProperties.SPLIT_THREAD_QUEUE_CAPACITY_DEFAULT);
        assertThat(properties.isSplitThreadAllowCoreThreadTimeout()).isFalse();
        assertThat(properties.isSplitThreadWaitForTasksToCompleteOnShutdown()).isFalse();
    }
    
    @EnableConfigurationProperties({TaskProperties.class})
    private static class Config1 {
    }
}
