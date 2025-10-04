package com.embabel.agent.flow.taskrunner;

import com.embabel.agent.flow.taskrunner.properties.TaskProperties;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.support.BeanDefinitionBuilder;
import org.springframework.beans.factory.support.BeanDefinitionRegistry;
import org.springframework.cloud.dataflow.core.dsl.TaskAppNode;
import org.springframework.cloud.dataflow.core.dsl.TaskParser;
import org.springframework.cloud.dataflow.core.dsl.TaskVisitor;
import org.springframework.cloud.dataflow.core.dsl.TransitionNode;
import org.springframework.context.EnvironmentAware;
import org.springframework.core.env.Environment;

/**
 * Creates the Steps necessary to execute the directed graph of a Composed Task.
 */
@Slf4j
public class StepBeanFactory implements EnvironmentAware {
    
    @Autowired 
    private Environment env;
    
    TaskProperties properties = composedTaskProperties();
    
    @Autowired 
    private BeanFactory registry;
    
    public void registerBeanDefinitions(String dsl) {
        TaskParser taskParser = new TaskParser("bean-registration", dsl, false, true);
        Map<String, TaskAppNodeHolder> taskSuffixMap = getTaskApps(taskParser);
        
        for (String taskName : taskSuffixMap.keySet()) {
            // handles the possibility that multiple instances of
            // task definition exist in a composed task
            for (int taskSuffix = 0; taskSuffixMap.get(taskName).count > taskSuffix; taskSuffix++) {
                BeanDefinitionBuilder builder =
                        BeanDefinitionBuilder.rootBeanDefinition(TaskRunnerStepFactory.class);
                builder.addConstructorArgValue(properties);
                builder.addConstructorArgValue(String.format("%s_%s", taskName, taskSuffix));
                builder.addConstructorArgValue(taskName);
                builder.addPropertyValue(
                        "taskSpecificProps",
                        getPropertiesForTask(taskName, properties, taskSuffixMap.get(taskName)));
                String args = "";
                builder.addPropertyValue("arguments", args);
                
                if (!registry.containsBean(String.format("%s_%s", taskName, taskSuffix))) {
                    ((BeanDefinitionRegistry) registry)
                            .registerBeanDefinition(
                                    String.format("%s_%s", taskName, taskSuffix), 
                                    builder.getBeanDefinition());
                } else {
                    log.warn("Step Bean for Task Name [{}] already exists in the Bean Registry.", taskName);
                }
            }
        }
    }
    
    private Map<String, String> getPropertiesForTask(
            String taskName, TaskProperties properties, TaskAppNodeHolder holder) {
        Map<String, String> deploymentProperties = new HashMap<>();
        return deploymentProperties;
    }
    
    @Override
    public void setEnvironment(Environment environment) {
        this.env = environment;
    }
    
    private TaskProperties composedTaskProperties() {
        TaskProperties properties = new TaskProperties();
        properties.setGraph(getPropertyValue("graph"));
        return properties;
    }
    
    /**
     * @return a {@link Map} of task app name as the key and the number of times it occurs as the
     *     value.
     */
    private Map<String, TaskAppNodeHolder> getTaskApps(TaskParser taskParser) {
        TaskAppsMapCollector collector = new TaskAppsMapCollector();
        taskParser.parse().accept(collector);
        return collector.getTaskApps();
    }
    
    private String getPropertyValue(String key) {
        RelaxedNames relaxedNames = new RelaxedNames(key);
        String result = null;
        Iterator<String> iter = relaxedNames.iterator();
        while (iter.hasNext()) {
            String relaxedName = iter.next();
            if (this.env.containsProperty(relaxedName)) {
                result = this.env.getProperty(relaxedName);
                break;
            }
        }
        return result;
    }
    
    /**
     * Simple visitor that discovers all the tasks in use in the composed task definition.
     */
    static class TaskAppsMapCollector extends TaskVisitor {
        
        Map<String, TaskAppNodeHolder> taskApps = new HashMap<>();
        
        @Override
        public void visit(TaskAppNode taskApp) {
            if (taskApps.containsKey(taskApp.getName())) {
                int updatedCount = taskApps.get(taskApp.getName()).count + 1;
                taskApps.put(taskApp.getName(), new TaskAppNodeHolder(taskApp, updatedCount));
            } else {
                taskApps.put(taskApp.getName(), new TaskAppNodeHolder(taskApp, 0));
            }
        }
        
        @Override
        public void visit(TransitionNode transition) {
            if (transition.isTargetApp()) {
                if (taskApps.containsKey(transition.getTargetApp().getName())) {
                    int updatedCount = taskApps.get(transition.getTargetApp().getName()).count + 1;
                    taskApps.put(
                            transition.getTargetApp().getName(),
                            new TaskAppNodeHolder(transition.getTargetApp(), updatedCount));
                } else {
                    taskApps.put(
                            transition.getTargetApp().getName(),
                            new TaskAppNodeHolder(transition.getTargetApp(), 0));
                }
            }
        }
        
        public Map<String, TaskAppNodeHolder> getTaskApps() {
            return taskApps;
        }
    }
    
    static class TaskAppNodeHolder {
        TaskAppNode taskAppNode;
        int count;
        
        TaskAppNodeHolder(TaskAppNode taskAppNode, int count) {
            this.taskAppNode = taskAppNode;
            this.count = count;
        }
    }
}
