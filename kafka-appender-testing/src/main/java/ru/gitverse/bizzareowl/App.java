package ru.gitverse.bizzareowl;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class App {

    public final static Logger LOG = LogManager.getLogger(App.class);

    public static void main( String[] args ) throws InterruptedException {
        LOG.info("Using Kafka Appender");
        Thread.sleep(10000);
    }
}
