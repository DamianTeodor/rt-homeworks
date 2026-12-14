package ssatr.device;

import java.util.Locale;
import java.util.concurrent.BlockingQueue;

/**
 * TASK SPORADIC: tratează alarmele de temperatură.
 *
 * Evenimentele sosesc în coada alarmEvents (puse de taskul periodic).
 * Intervalul minim între sosiri este MIN_INTERARRIVAL_MS: între două eliberări
 * ale taskului (două alarme publicate) trebuie să treacă cel puțin atât.
 * Intervalul este impus de cod: evenimentele care sosesc mai des sunt
 * respinse, ca să nu fie inundat brokerul.
 */
public class SporadicAlarmTask implements Runnable {

    static final long MIN_INTERARRIVAL_MS = 5000;

    private final String deviceId;
    private final MqttConnection mqtt;
    private final BlockingQueue<Double> alarmEvents;
    private final PeriodicTelemetryTask periodic;

    public SporadicAlarmTask(String deviceId, MqttConnection mqtt,
                             BlockingQueue<Double> alarmEvents, PeriodicTelemetryTask periodic) {
        this.deviceId = deviceId;
        this.mqtt = mqtt;
        this.alarmEvents = alarmEvents;
        this.periodic = periodic;
    }

    @Override
    public void run() {
        long lastRelease = 0;

        try {
            while (true) {
                double temperature = alarmEvents.take();
                long arrival = System.currentTimeMillis();
                long sinceLast = arrival - lastRelease;

                if (sinceLast < MIN_INTERARRIVAL_MS) {
                    System.out.printf(Locale.US,
                            "[sporadic] Alarma respinsa: au trecut doar %d ms (minim %d ms)%n",
                            sinceLast, MIN_INTERARRIVAL_MS);
                    continue;
                }

                lastRelease = arrival;
                String alarm = String.format(Locale.US, "%s;%d;%.2f;%.2f",
                        deviceId, arrival, temperature, periodic.getThreshold());
                mqtt.publish(Config.alarmTopic(deviceId), alarm);
                System.out.println("[sporadic] Publicata alarma: " + alarm);
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }
}
