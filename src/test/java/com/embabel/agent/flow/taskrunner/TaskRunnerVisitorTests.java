package com.embabel.agent.flow.taskrunner;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.embabel.agent.flow.taskrunner.configuration.TaskRunnerVisitorConfiguration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import lombok.SneakyThrows;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.JobInstance;
import org.springframework.batch.core.JobParameters;
import org.springframework.batch.core.StepExecution;
import org.springframework.batch.core.explore.JobExplorer;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.beans.factory.BeanCreationException;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.batch.BatchAutoConfiguration;
import org.springframework.boot.autoconfigure.context.PropertyPlaceholderAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.EmbeddedDataSourceConfiguration;
import org.springframework.boot.autoconfigure.orm.jpa.HibernateJpaAutoConfiguration;
import org.springframework.boot.autoconfigure.transaction.TransactionAutoConfiguration;
import org.springframework.context.ConfigurableApplicationContext;

public class TaskRunnerVisitorTests {
    
    private static final String INVALID_FLOW_MSG = "Invalid flow following * specifier.";
    
    private ConfigurableApplicationContext applicationContext;
    
    @AfterEach
    public void tearDown() {
        if (this.applicationContext != null) {
            this.applicationContext.close();
        }
    }
    
    @Test
    public void singleTest() {
        setupContextForGraph("AAA");
        Collection<StepExecution> stepExecutions = getStepExecutions();
        assertThat(stepExecutions.size()).isEqualTo(1);
        StepExecution stepExecution = stepExecutions.iterator().next();
        assertThat(stepExecution.getStepName()).isEqualTo("AAA_0");
    }
    
    @Test
    public void testFailedGraph() {
        setupContextForGraph("failedStep && AAA");
        Collection<StepExecution> stepExecutions = getStepExecutions();
        assertThat(stepExecutions.size()).isEqualTo(1);
        StepExecution stepExecution = stepExecutions.iterator().next();
        assertThat(stepExecution.getStepName()).isEqualTo("failedStep_0");
    }
    
    @Test
    public void testEmbeddedFailedGraph() {
        setupContextForGraph("AAA && failedStep && BBB");
        Collection<StepExecution> stepExecutions = getStepExecutions();
        assertThat(stepExecutions.size()).isEqualTo(2);
        List<StepExecution> sortedStepExecution = getSortedStepExecutions(stepExecutions);
        assertThat(sortedStepExecution.get(0).getStepName()).isEqualTo("AAA_0");
        assertThat(sortedStepExecution.get(1).getStepName()).isEqualTo("failedStep_0");
    }
    
    @Test
    public void testSequential() {
        setupContextForGraph("AAA && BBB && CCC");
        List<StepExecution> stepExecutions = getSortedStepExecutions(getStepExecutions());
        assertThat(stepExecutions.size()).isEqualTo(3);
        Iterator<StepExecution> iterator = stepExecutions.iterator();
        StepExecution stepExecution = iterator.next();
        assertThat(stepExecution.getStepName()).isEqualTo("AAA_0");
        stepExecution = iterator.next();
        assertThat(stepExecution.getStepName()).isEqualTo("BBB_0");
        stepExecution = iterator.next();
        assertThat(stepExecution.getStepName()).isEqualTo("CCC_0");
    }
    
    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3})
    public void splitTest(int threadCorePoolSize) {
        setupContextForGraph(
                "<AAA||BBB||CCC>",
                "--agent.flow.split-thread-core-pool-size=" + threadCorePoolSize);
        Collection<StepExecution> stepExecutions = getStepExecutions();
        Set<String> stepNames = getStepNames(stepExecutions);
        assertThat(stepExecutions.size()).isEqualTo(3);
        assertThat(stepNames.contains("AAA_0")).isTrue();
        assertThat(stepNames.contains("BBB_0")).isTrue();
        assertThat(stepNames.contains("CCC_0")).isTrue();
    }
    
    @ParameterizedTest
    @ValueSource(ints = {2, 5})
    public void nestedSplit(int threadCorePoolSize) {
        setupContextForGraph(
                "<<AAA || BBB> && CCC || DDD>",
                "--agent.flow.split-thread-core-pool-size=" + threadCorePoolSize);
        Collection<StepExecution> stepExecutions = getStepExecutions();
        Set<String> stepNames = getStepNames(stepExecutions);
        assertThat(stepExecutions.size()).isEqualTo(4);
        assertThat(stepNames.contains("AAA_0")).isTrue();
        assertThat(stepNames.contains("BBB_0")).isTrue();
        assertThat(stepNames.contains("CCC_0")).isTrue();
        assertThat(stepNames.contains("DDD_0")).isTrue();
    }
    
    @Test
    public void nestedSplitThreadPoolSize() {
        Throwable exception =
                assertThrows(
                        BeanCreationException.class,
                        () ->
                                setupContextForGraph(
                                        "<<AAA || BBB> && CCC || <DDD || EEE> && FFF>",
                                        "--agent.flow.split-thread-core-pool-size=2"));
        assertThat(exception.getCause().getMessage())
                .isEqualTo(
                        "Split thread core pool size 2 should be equal or greater than the "
                                + "depth of split flows 3. Try setting the composed task property "
                                + "splitThreadCorePoolSize");
    }
    
    @Test
    public void sequentialNestedSplitThreadPoolSize() {
        setupContextForGraph(
                "<<AAA || BBB> | <CCC || DDD>> && <EEE || FFF>",
                "--agent.flow.split-thread-core-pool-size=3");
        Collection<StepExecution> stepExecutions = getStepExecutions();
        Set<String> stepNames = getStepNames(stepExecutions);
        assertThat(stepExecutions.size()).isEqualTo(6);
        assertThat(stepNames.contains("AAA_0")).isTrue();
        assertThat(stepNames.contains("BBB_0")).isTrue();
        assertThat(stepNames.contains("CCC_0")).isTrue();
        assertThat(stepNames.contains("DDD_0")).isTrue();
        assertThat(stepNames.contains("EEE_0")).isTrue();
        assertThat(stepNames.contains("FFF_0")).isTrue();
    }
    
    @Test
    public void twoSplitTest() {
        setupContextForGraph("<AAA|| BBB||CCC> && <DDD||EEE>");
        Collection<StepExecution> stepExecutions = getStepExecutions();
        Set<String> stepNames = getStepNames(stepExecutions);
        assertThat(stepExecutions.size()).isEqualTo(5);
        assertThat(stepNames.contains("AAA_0")).isTrue();
        assertThat(stepNames.contains("BBB_0")).isTrue();
        assertThat(stepNames.contains("CCC_0")).isTrue();
        assertThat(stepNames.contains("DDD_0")).isTrue();
        assertThat(stepNames.contains("EEE_0")).isTrue();
    }
    
    @Test
    public void testSequentialAndSplit() {
        setupContextForGraph("AAA && <BBB||CCC|| DDD> && EEE");
        Collection<StepExecution> stepExecutions = getStepExecutions();
        Set<String> stepNames = getStepNames(stepExecutions);
        assertThat(stepExecutions.size()).isEqualTo(5);
        assertThat(stepNames.contains("AAA_0")).isTrue();
        assertThat(stepNames.contains("BBB_0")).isTrue();
        assertThat(stepNames.contains("CCC_0")).isTrue();
        assertThat(stepNames.contains("DDD_0")).isTrue();
        assertThat(stepNames.contains("EEE_0")).isTrue();
        List<StepExecution> sortedStepExecution = getSortedStepExecutions(stepExecutions);
        assertThat(sortedStepExecution.get(0).getStepName()).isEqualTo("AAA_0");
        assertThat(sortedStepExecution.get(4).getStepName()).isEqualTo("EEE_0");
    }
    
    @Test
    public void testSequentialTransitionAndSplit() {
        setupContextForGraph("AAA && FFF 'FAILED' -> EEE && <BBB||CCC> && DDD");
        Collection<StepExecution> stepExecutions = getStepExecutions();
        Set<String> stepNames = getStepNames(stepExecutions);
        assertThat(stepExecutions.size()).isEqualTo(5);
        assertThat(stepNames.contains("AAA_0")).isTrue();
        assertThat(stepNames.contains("BBB_0")).isTrue();
        assertThat(stepNames.contains("CCC_0")).isTrue();
        assertThat(stepNames.contains("DDD_0")).isTrue();
        assertThat(stepNames.contains("FFF_0")).isTrue();
        List<StepExecution> sortedStepExecution = getSortedStepExecutions(stepExecutions);
        assertThat(sortedStepExecution.get(0).getStepName()).isEqualTo("AAA_0");
        assertThat(sortedStepExecution.get(4).getStepName()).isEqualTo("DDD_0");
    }
    
    @Test
    public void testSequentialTransitionAndSplitFailedInvalid() {
        verifyExceptionThrown(
                INVALID_FLOW_MSG, "AAA && failedStep 'FAILED' -> EEE -> FFF && <BBB | |CCC> && DDD");
    }
    
    @Test
    public void testSequentialTransitionAndSplitFailed() {
        setupContextForGraph("AAA && failedStep 'FAILED' -> EEE && FFF && <BBB||CCC> && DDD");
        Collection<StepExecution> stepExecutions = getStepExecutions();
        Set<String> stepNames = getStepNames(stepExecutions);
        assertThat(stepExecutions.size()).isEqualTo(3);
        assertThat(stepNames.contains("AAA_0")).isTrue();
        assertThat(stepNames.contains("failedStep_0")).isTrue();
        assertThat(stepNames.contains("EEE_0")).isTrue();
    }
    
    @Test
    public void testSequentialAndFailedSplit() {
        setupContextForGraph("AAA && <BBB|| failedStep| |DDD> && EEE");
        Collection<StepExecution> stepExecutions = getStepExecutions();
        Set<String> stepNames = getStepNames(stepExecutions);
        assertThat(stepExecutions.size()).isEqualTo(4);
        assertThat(stepNames.contains("AAA_0")).isTrue();
        assertThat(stepNames.contains("BBB_0")).isTrue();
        assertThat(stepNames.contains("DDD_0")).isTrue();
        assertThat(stepNames.contains("failedStep_0")).isTrue();
    }
    
    @Test
    public void testSequentialAndSplitWithFlow() {
        setupContextForGraph("AAA && <BBB && FFF||CCC||DDD> && EEE");
        Collection<StepExecution> stepExecutions = getStepExecutions();
        Set<String> stepNames = getStepNames(stepExecutions);
        assertThat(stepExecutions.size()).isEqualTo(6);
        assertThat(stepNames.contains("AAA_0")).isTrue();
        assertThat(stepNames.contains("BBB_0")).isTrue();
        assertThat(stepNames.contains("CCC_0")).isTrue();
        assertThat(stepNames.contains("DDD_0")).isTrue();
        assertThat(stepNames.contains("EEE_0")).isTrue();
        assertThat(stepNames.contains("FFF_0")).isTrue();
        List<StepExecution> sortedStepExecution = getSortedStepExecutions(stepExecutions);
        assertThat(sortedStepExecution.get(0).getStepName()).isEqualTo("AAA_0");
        assertThat(sortedStepExecution.get(5).getStepName()).isEqualTo("EEE_0");
    }
    
    @Test
    public void testFailedBasicTransition() {
        setupContextForGraph("failedStep 'FAILED' -> AAA -> BBB");
        Collection<StepExecution> stepExecutions = getStepExecutions();
        Set<String> stepNames = getStepNames(stepExecutions);
        assertThat(stepExecutions.size()).isEqualTo(2);
        assertThat(stepNames.contains("failedStep_0")).isTrue();
        assertThat(stepNames.contains("AAA_0")).isTrue();
    }
    
    @Test
    public void testSuccessBasicTransition() {
        setupContextForGraph("AAA 'FAILED' -> BBB -> CCC");
        Collection<StepExecution> stepExecutions = getStepExecutions();
        Set<String> stepNames = getStepNames(stepExecutions);
        assertThat(stepExecutions.size()).isEqualTo(2);
        assertThat(stepNames.contains("AAA_0")).isTrue();
        assertThat(stepNames.contains("CCC_0")).isTrue();
    }
    
    @Test
    public void testSuccessBasicTransitionWithSequence() {
        verifyExceptionThrown(INVALID_FLOW_MSG, "AAA 'FAILED' -> BBB -> CCC && DDD && EEE");
    }
    
    @Test
    public void testSuccessBasicTransitionWithTransition() {
        setupContextForGraph("AAA 'FAILED' -> BBB && CCC 'FAILED' -> DDD -> EEE");
        Collection<StepExecution> stepExecutions = getStepExecutions();
        Set<String> stepNames = getStepNames(stepExecutions);
        assertThat(stepExecutions.size()).isEqualTo(3);
        assertThat(stepNames.contains("AAA_0")).isTrue();
        assertThat(stepNames.contains("CCC_0")).isTrue();
        assertThat(stepNames.contains("EEE_0")).isTrue();
        List<StepExecution> sortedStepExecution = getSortedStepExecutions(stepExecutions);
        assertThat(sortedStepExecution.get(0).getStepName()).isEqualTo("AAA_0");
        assertThat(sortedStepExecution.get(2).getStepName()).isEqualTo("EEE_0");
    }
    
    @Test
    public void testSequenceFollowedBySuccessBasicTransitionSequence() {
        verifyExceptionThrown(INVALID_FLOW_MSG, "DDD && AAA 'FAILED' -> BBB -> CCC && EEE");
    }
    
    @Test
    public void testWildCardOnlyInLastPosition() {
        setupContextForGraph("AAA 'FAILED' -> BBB && CCC '*' -> DDD");
        Collection<StepExecution> stepExecutions = getStepExecutions();
        Set<String> stepNames = getStepNames(stepExecutions);
        assertThat(stepExecutions.size()).isEqualTo(3);
        assertThat(stepNames.contains("AAA_0")).isTrue();
        assertThat(stepNames.contains("CCC_0")).isTrue();
        assertThat(stepNames.contains("DDD_0")).isTrue();
        List<StepExecution> sortedStepExecution = getSortedStepExecutions(stepExecutions);
        assertThat(sortedStepExecution.get(0).getStepName()).isEqualTo("AAA_0");
        assertThat(sortedStepExecution.get(2).getStepName()).isEqualTo("DDD_0");
    }
    
    @Test
    public void failedStepTransitionWithDuplicateTaskNameTest() {
        verifyExceptionThrown(
                "Problems found when validating 'failedStep 'FAILED' -> BBB && CCC && BBB && EEE': "
                        + "[166E: (pos 38): duplicate app name. Use a "
                        + "label to ensure uniqueness]",
                "failedStep 'FAILED' -> BBB && CCC && BBB && EEE");
    }
    
    @Test
    public void successStepTransitionWithDuplicateTaskNameTest() {
        verifyExceptionThrown(
                "Problems found when validating 'AAA 'FAILED' -> "
                        + "BBB -> CCC && BBB && EEE': [166E: (pos 33): "
                        + "duplicate app name. Use a label to ensure "
                        + "uniqueness]",
                "AAA 'FAILED' -> BBB -> CCC && BBB && EEE");
    }
    
    private Set<String> getStepNames(Collection<StepExecution> stepExecutions) {
        Set<String> result = new HashSet<>();
        for (StepExecution stepExecution : stepExecutions) {
            result.add(stepExecution.getStepName());
        }
        return result;
    }
    
    private void setupContextForGraph(String graph, String... args) {
        List<String> argsForCtx = new ArrayList<>(Arrays.asList(args));
        argsForCtx.add("--spring.batch.initialize-schema=always");
        argsForCtx.add("--spring.main.web-application-type=none");
        argsForCtx.add("--spring.batch.jdbc.table-prefix=BATCH_");
        setupAppContextForGraph(graph, argsForCtx.toArray(new String[0]));
    }
    
    @SneakyThrows
    private void setupAppContextForGraph(String graph, String[] args) {
        this.applicationContext =
                SpringApplication.run(
                        new Class[] {
                            TaskRunnerConfiguration.class,
                            TaskRunnerVisitorConfiguration.class,
                            PropertyPlaceholderAutoConfiguration.class,
                            EmbeddedDataSourceConfiguration.class,
                            HibernateJpaAutoConfiguration.class,
                            TransactionAutoConfiguration.class,
                            BatchAutoConfiguration.class
                        },
                        args);
        JobFactory jobFactory = this.applicationContext.getBean(JobFactory.class);
        Job job = jobFactory.getObject(UUID.randomUUID().toString(), graph);
        JobRepository jobRepository = this.applicationContext.getBean(JobRepository.class);
        JobExecution jobExecution =
                jobRepository.createJobExecution("job", new JobParameters());
        job.execute(jobExecution);
    }
    
    private Collection<StepExecution> getStepExecutions() {
        JobExplorer jobExplorer = this.applicationContext.getBean(JobExplorer.class);
        List<JobInstance> jobInstances = jobExplorer.findJobInstancesByJobName("job", 0, 1);
        assertThat(jobInstances.size()).isEqualTo(1);
        JobInstance jobInstance = jobInstances.get(0);
        List<JobExecution> jobExecutions = jobExplorer.getJobExecutions(jobInstance);
        assertThat(jobExecutions.size()).isEqualTo(1);
        JobExecution jobExecution = jobExecutions.get(0);
        return jobExecution.getStepExecutions();
    }
    
    private List<StepExecution> getSortedStepExecutions(Collection<StepExecution> stepExecutions) {
        List<StepExecution> result = new ArrayList<>(stepExecutions);
        result.sort(Comparator.comparing(StepExecution::getStartTime));
        return result;
    }
    
    private void verifyExceptionThrown(String message, String graph) {
        Throwable exception =
                assertThrows(BeanCreationException.class, () -> setupContextForGraph(graph));
        Throwable nested = exception.getCause();
        assertThat(nested.getMessage()).isEqualTo(message);
    }
}
