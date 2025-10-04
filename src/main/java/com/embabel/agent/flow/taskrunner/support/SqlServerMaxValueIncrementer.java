package com.embabel.agent.flow.taskrunner.support;

import javax.sql.DataSource;
import org.springframework.jdbc.support.incrementer.AbstractSequenceMaxValueIncrementer;

/**
 * Incrementer using SQL Server's sequence.
 */
public class SqlServerSequenceMaxValueIncrementer extends AbstractSequenceMaxValueIncrementer {
    
    public SqlServerSequenceMaxValueIncrementer(DataSource dataSource, String incrementerName) {
        super(dataSource, incrementerName);
    }
    
    @Override
    protected String getSequenceQuery() {
        return "select next value for " + getIncrementerName();
    }
}
