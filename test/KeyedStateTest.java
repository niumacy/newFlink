package test;

import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.operators.AbstractKeyedProcessOperator;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

public class KeyedStateTest {

    public static class TestFunction extends KeyedProcessFunction<Long, String, String> {
        
        private ValueState<Long> countState;
        
        @Override
        public void open(Configuration parameters) throws Exception {
            super.open(parameters);
            countState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("count", Types.LONG)
            );
        }
        
        @Override
        public void processElement(String value, Context ctx, Collector<String> out) throws Exception {
            Long count = countState.value();
            if (count == null) {
                count = 0L;
            }
            count++;
            countState.update(count);
            out.collect("Key: " + ctx.getCurrentKey() + ", Count: " + count);
        }
    }
}
