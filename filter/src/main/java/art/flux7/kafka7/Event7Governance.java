package art.flux7.kafka7;

import io.kroxylicious.proxy.filter.Filter;
import io.kroxylicious.proxy.filter.FilterFactory;
import io.kroxylicious.proxy.filter.FilterFactoryContext;
import io.kroxylicious.proxy.plugin.Plugin;
import io.kroxylicious.proxy.plugin.Plugins;

/**
 * Filter factory, discovered via ServiceLoader. The class name is the
 * {@code type} referenced in kroxylicious-config.yaml filter definitions.
 */
@Plugin(configType = Event7GovernanceConfig.class)
public class Event7Governance implements FilterFactory<Event7GovernanceConfig, Event7GovernanceConfig> {

    @Override
    public Event7GovernanceConfig initialize(FilterFactoryContext context,
                                             Event7GovernanceConfig config) {
        return Plugins.requireConfig(this, config);
    }

    @Override
    public Filter createFilter(FilterFactoryContext context,
                               Event7GovernanceConfig config) {
        return new Event7GovernanceFilter(config);
    }
}
