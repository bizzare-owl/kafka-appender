package ru.gitverse.bizzareowl;


import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.IntegerSerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.logging.log4j.core.Appender;
import org.apache.logging.log4j.core.Core;
import org.apache.logging.log4j.core.Filter;
import org.apache.logging.log4j.core.Layout;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.apache.logging.log4j.core.config.plugins.Plugin;
import org.apache.logging.log4j.core.config.plugins.PluginAttribute;
import org.apache.logging.log4j.core.config.plugins.PluginElement;
import org.apache.logging.log4j.core.config.plugins.PluginFactory;
import java.io.Serializable;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;

@Plugin(
        name = "KafkaAppender",
        category = Core.CATEGORY_NAME,
        elementType = Appender.ELEMENT_TYPE
)
public class KafkaAppender extends AbstractAppender {

    private final KafkaProducer<Integer, String> kafkaProducer;
    private final String topic;

    protected KafkaAppender(String bootstrapServer, String topic, String name, Filter filter, Layout<? extends Serializable> layout, boolean ignoreExceptions, Property[] properties) {
        super(name, filter, layout, ignoreExceptions, properties);

        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrapServer);
        props.put("key.serializer", IntegerSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());

        this.kafkaProducer = new KafkaProducer<>(props);
        this.topic = topic;
    }

    @PluginFactory
    public static KafkaAppender getInstance(
            @PluginAttribute("name") String name,
            @PluginAttribute("bootstrapServer") String bootstrapServer,
            @PluginAttribute("topic") String topic,
            @PluginElement("Layout") Layout<? extends Serializable> layout,
            @PluginElement("Filter") Filter filter
    ) {
        return new KafkaAppender(bootstrapServer, topic, name, filter, layout, true, null);
    }

    @Override
    public void append(LogEvent event) {
        final ProducerRecord<Integer, String> logRecord = new ProducerRecord<>(topic, event.getLevel().intLevel(), event.getMessage().getFormattedMessage());
        kafkaProducer.send(logRecord);
    }
}
