package dev.slotlab;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ConfigurableApplicationContext;

@SpringBootApplication
public class SlotLabApplication {

    public static void main(String[] args) {
        ConfigurableApplicationContext ctx = SpringApplication.run(SlotLabApplication.class, args);
        if (Boolean.parseBoolean(ctx.getEnvironment().getProperty("slotlab.reconcile.run-once", "false"))) {
            System.exit(SpringApplication.exit(ctx));
        }
    }
}
