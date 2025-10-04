package com.embabel.agent.flow.taskrunner.properties;

import java.util.HashMap;
import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.NestedConfigurationProperty;

/**
 * Configuration properties used to setup the ComposedTaskRunner.
 */
@ConfigurationProperties(prefix = "agent.flow")
public class TaskProperties {
    
    public static final int MAX_WAIT_TIME_DEFAULT = 0;
    public static final int INTERVAL_TIME_BETWEEN_CHECKS_DEFAULT = 10000;
    public static final int SPLIT_THREAD_CORE_POOL_SIZE_DEFAULT = 4;
    public static final int SPLIT_THREAD_KEEP_ALIVE_SECONDS_DEFAULT = 60;
    public static final int SPLIT_THREAD_MAX_POOL_SIZE_DEFAULT = Integer.MAX_VALUE;
    public static final int SPLIT_THREAD_QUEUE_CAPACITY_DEFAULT = Integer.MAX_VALUE;
    
    /**
     * The maximum amount of time in millis that a individual step can run before the execution of the
     * Composed task is failed.
     */
    private int maxWaitTime = MAX_WAIT_TIME_DEFAULT;
    
    /**
     * The amount of time in millis that the Composed TaskRunner will wait between checks of the
     * database to see if a task has completed.
     */
    private int intervalTimeBetweenChecks = INTERVAL_TIME_BETWEEN_CHECKS_DEFAULT;
    
    /** The DSL for the composed task directed graph. */
    private String graph;
    
    /** The properties to be used for each of the tasks as well as their deployments. */
    private String composedTaskProperties;
    
    /** The arguments to be used for each of the tasks. */
    private String composedTaskArguments;
    
    /** Properties for defining task app arguments. */
    @NestedConfigurationProperty
    private Map<String, String> composedTaskAppArguments = new HashMap<>();
    
    /** Properties for defining task app properties. */
    @NestedConfigurationProperty
    private Map<String, String> composedTaskAppProperties = new HashMap<>();
    
    /** Specifies whether to allow split core threads to timeout. Default is false; */
    private boolean splitThreadAllowCoreThreadTimeout;
    
    /** Split's core pool size. Default is 4; */
    private int splitThreadCorePoolSize = SPLIT_THREAD_CORE_POOL_SIZE_DEFAULT;
    
    /** Split's thread keep alive seconds. Default is 60. */
    private int splitThreadKeepAliveSeconds = SPLIT_THREAD_KEEP_ALIVE_SECONDS_DEFAULT;
    
    /** Split's maximum pool size. Default is {@code Integer.MAX_VALUE}. */
    private int splitThreadMaxPoolSize = SPLIT_THREAD_MAX_POOL_SIZE_DEFAULT;
    
    /** Capacity for Split's BlockingQueue. Default is {@code Integer.MAX_VALUE}. */
    private int splitThreadQueueCapacity = SPLIT_THREAD_QUEUE_CAPACITY_DEFAULT;
    
    /**
     * Whether to wait for scheduled tasks to complete on shutdown, not interrupting running tasks and
     * executing all tasks in the queue. Default is false;
     */
    private boolean splitThreadWaitForTasksToCompleteOnShutdown;
    
    /**
     * Allows a single Composed TaskRunner instance to be re-executed without changing the parameters.
     * Default is false which means a Composed TaskRunner instance can only be executed once with a
     * given set of parameters, if true it can be re-executed.
     */
    private boolean incrementInstanceEnabled = true;
    
    public int getMaxWaitTime() {
        return this.maxWaitTime;
    }
    
    public void setMaxWaitTime(int maxWaitTime) {
        this.maxWaitTime = maxWaitTime;
    }
    
    public int getIntervalTimeBetweenChecks() {
        return intervalTimeBetweenChecks;
    }
    
    public void setIntervalTimeBetweenChecks(int intervalTimeBetweenChecks) {
        this.intervalTimeBetweenChecks = intervalTimeBetweenChecks;
    }
    
    public String getGraph() {
        return this.graph;
    }
    
    public void setGraph(String graph) {
        this.graph = graph;
    }
    
    public String getComposedTaskProperties() {
        return this.composedTaskProperties;
    }
    
    public void setComposedTaskProperties(String composedTaskProperties) {
        this.composedTaskProperties = composedTaskProperties;
    }
    
    public String getComposedTaskArguments() {
        return this.composedTaskArguments;
    }
    
    public void setComposedTaskArguments(String composedTaskArguments) {
        this.composedTaskArguments = composedTaskArguments;
    }
    
    public Map<String, String> getComposedTaskAppArguments() {
        return composedTaskAppArguments;
    }
    
    public void setComposedTaskAppArguments(Map<String, String> composedTaskAppArguments) {
        this.composedTaskAppArguments = composedTaskAppArguments;
    }
    
    public Map<String, String> getComposedTaskAppProperties() {
        return composedTaskAppProperties;
    }
    
    public void setComposedTaskAppProperties(Map<String, String> composedTaskAppProperties) {
        this.composedTaskAppProperties = composedTaskAppProperties;
    }
    
    public boolean isSplitThreadAllowCoreThreadTimeout() {
        return splitThreadAllowCoreThreadTimeout;
    }
    
    public void setSplitThreadAllowCoreThreadTimeout(boolean splitThreadAllowCoreThreadTimeout) {
        this.splitThreadAllowCoreThreadTimeout = splitThreadAllowCoreThreadTimeout;
    }
    
    public int getSplitThreadCorePoolSize() {
        return splitThreadCorePoolSize;
    }
    
    public void setSplitThreadCorePoolSize(int splitThreadCorePoolSize) {
        this.splitThreadCorePoolSize = splitThreadCorePoolSize;
    }
    
    public int getSplitThreadKeepAliveSeconds() {
        return splitThreadKeepAliveSeconds;
    }
    
    public void setSplitThreadKeepAliveSeconds(int splitThreadKeepAliveSeconds) {
        this.splitThreadKeepAliveSeconds = splitThreadKeepAliveSeconds;
    }
    
    public int getSplitThreadMaxPoolSize() {
        return splitThreadMaxPoolSize;
    }
    
    public void setSplitThreadMaxPoolSize(int splitThreadMaxPoolSize) {
        this.splitThreadMaxPoolSize = splitThreadMaxPoolSize;
    }
    
    public int getSplitThreadQueueCapacity() {
        return splitThreadQueueCapacity;
    }
    
    public void setSplitThreadQueueCapacity(int splitThreadQueueCapacity) {
        this.splitThreadQueueCapacity = splitThreadQueueCapacity;
    }
    
    public boolean isSplitThreadWaitForTasksToCompleteOnShutdown() {
        return splitThreadWaitForTasksToCompleteOnShutdown;
    }
    
    public void setSplitThreadWaitForTasksToCompleteOnShutdown(
            boolean splitThreadWaitForTasksToCompleteOnShutdown) {
        this.splitThreadWaitForTasksToCompleteOnShutdown = 
                splitThreadWaitForTasksToCompleteOnShutdown;
    }
    
    public boolean isIncrementInstanceEnabled() {
        return incrementInstanceEnabled;
    }
    
    public void setIncrementInstanceEnabled(boolean incrementInstanceEnabled) {
        this.incrementInstanceEnabled = incrementInstanceEnabled;
    }
}
