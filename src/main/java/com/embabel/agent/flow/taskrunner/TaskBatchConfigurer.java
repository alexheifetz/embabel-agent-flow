package com.embabel.agent.flow.taskrunner;

import com.embabel.agent.flow.taskrunner.support.SqlServerSequenceMaxValueIncrementer;
import com.embabel.agent.flow.taskrunner.support.TaskException;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;
import javax.persistence.EntityManagerFactory;
import javax.sql.DataSource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.explore.JobExplorer;
import org.springframework.batch.core.explore.support.JobExplorerFactoryBean;
import org.springframework.batch.core.repository.ExecutionContextSerializer;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.repository.support.JobRepositoryFactoryBean;
import org.springframework.batch.item.database.support.DefaultDataFieldMaxValueIncrementerFactory;
import org.springframework.batch.support.DatabaseType;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.batch.BasicBatchConfigurer;
import org.springframework.boot.autoconfigure.batch.BatchProperties;
import org.springframework.boot.autoconfigure.batch.JpaBatchConfigurer;
import org.springframework.boot.autoconfigure.transaction.TransactionManagerCustomizers;
import org.springframework.boot.context.properties.PropertyMapper;
import org.springframework.jdbc.support.MetaDataAccessException;
import org.springframework.jdbc.support.incrementer.DataFieldMaxValueIncrementer;
import org.springframework.util.StringUtils;

/**
 * A BatchConfigurer for Task Runner that will establish the transaction isolation level to READ_COMMITTED.
 */
@Slf4j
public class TaskBatchConfigurer extends JpaBatchConfigurer {
    
    private DataSource incrementerDataSource;
    private Map<String, DataFieldMaxValueIncrementer> incrementerMap;
    private BatchProperties batchProperties;
    
    @Autowired 
    private ExecutionContextSerializer contextSerializer;
    
    /**
     * Create a new {@link BasicBatchConfigurer} instance.
     * 
     * @param properties the batch properties
     * @param dataSource the underlying data source
     * @param transactionManagerCustomizers transaction manager customizers (or {@code null})
     * @param entityManagerFactory the entity manager factory
     */
    protected TaskBatchConfigurer(
            BatchProperties properties,
            DataSource dataSource,
            TransactionManagerCustomizers transactionManagerCustomizers,
            EntityManagerFactory entityManagerFactory) {
        super(properties, dataSource, transactionManagerCustomizers, entityManagerFactory);
        this.incrementerDataSource = dataSource;
        this.incrementerMap = new HashMap<>();
        this.batchProperties = properties;
    }
    
    protected JobRepository createJobRepository() {
        return getJobRepository();
    }
    
    @Override
    public JobRepository getJobRepository() {
        // @formatter:off
        JobRepositoryFactoryBean factory = new JobRepositoryFactoryBean();
        DefaultDataFieldMaxValueIncrementerFactory incrementerFactory =
                new DefaultDataFieldMaxValueIncrementerFactory(this.incrementerDataSource) {
                    @Override
                    public DataFieldMaxValueIncrementer getIncrementer(String incrementerType,
                            String incrementerName) {
                        return getIncrementerForApp(incrementerName);
                    }
                };
        
        factory.setIncrementerFactory(incrementerFactory);
        factory.setTablePrefix(batchProperties.getJdbc().getTablePrefix());
        factory.setDataSource(this.incrementerDataSource);
        factory.setTransactionManager(this.getTransactionManager());
        factory.setSerializer(contextSerializer);
        factory.setIsolationLevelForCreate("ISOLATION_REPEATABLE_READ");
        try {
            factory.afterPropertiesSet();
            return factory.getObject();
        } catch (Exception exception) {
            throw new TaskException(exception.getMessage());
        }
        // @formatter:on
    }
    
    @Override
    protected JobExplorer createJobExplorer() throws Exception {
        PropertyMapper map = PropertyMapper.get();
        JobExplorerFactoryBean factory = new JobExplorerFactoryBean();
        factory.setSerializer(contextSerializer);
        factory.setDataSource(this.incrementerDataSource);
        map.from(this.batchProperties.getJdbc()::getTablePrefix)
                .whenHasText()
                .to(factory::setTablePrefix);
        factory.afterPropertiesSet();
        return factory.getObject();
    }
    
    private DataFieldMaxValueIncrementer getIncrementerForApp(String incrementerName) {
        DefaultDataFieldMaxValueIncrementerFactory incrementerFactory =
                new DefaultDataFieldMaxValueIncrementerFactory(this.incrementerDataSource);
        DataFieldMaxValueIncrementer incrementer = null;
        
        if (incrementerMap.containsKey(incrementerName)) {
            return incrementerMap.get(incrementerName);
        }
        
        if (this.incrementerDataSource != null) {
            String databaseType;
            try {
                databaseType = DatabaseType.fromMetaData(this.incrementerDataSource).name();
            } catch (MetaDataAccessException e) {
                throw new IllegalStateException(e);
            }
            
            if (StringUtils.hasText(databaseType) && databaseType.equals("SQLSERVER")) {
                if (isSqlServerTableSequenceAvailable(incrementerName)) {
                    incrementer =
                            new SqlServerSequenceMaxValueIncrementer(this.incrementerDataSource, incrementerName);
                    incrementerMap.put(incrementerName, incrementer);
                }
            }
            
            if (incrementer == null) {
                try {
                    incrementer =
                            incrementerFactory.getIncrementer(
                                    DatabaseType.fromMetaData(this.incrementerDataSource).name(),
                                    incrementerName);
                    incrementerMap.put(incrementerName, incrementer);
                } catch (Exception exception) {
                    log.warn(exception.getMessage(), exception);
                }
            }
        }
        
        return incrementer;
    }
    
    private boolean isSqlServerTableSequenceAvailable(String incrementerName) {
        boolean result = false;
        DatabaseMetaData metaData;
        Connection connection = null;
        try {
            connection = this.incrementerDataSource.getConnection();
            metaData = connection.getMetaData();
            String[] types = {"TABLE"};
            ResultSet tables = metaData.getTables(null, null, "%", types);
            while (tables.next()) {
                System.out.println(tables.getString("TABLE_NAME"));
                if (tables.getString("TABLE_NAME").equalsIgnoreCase(incrementerName)) {
                    result = true;
                    break;
                }
            }
        } catch (SQLException sqe) {
            log.warn(sqe.getMessage(), sqe);
        } finally {
            if (connection != null) {
                try {
                    connection.close();
                } catch (SQLException sqe) {
                    log.warn(sqe.getMessage(), sqe);
                }
            }
        }
        return result;
    }
}
