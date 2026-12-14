package ssatr.device;

import java.util.Locale;
import java.util.concurrent.BlockingQueue;

/**
 * TASK PERIODIC, cu perioada T = periodMs: fiecare job citește senzorul și
 * publică valoarea pe topic-ul de telemetrie.
 *
 * Dacă temperatura depășește pragul, taskul NU tratează el alarma, ci doar
 * semnalează un eveniment în coada alarmEvents. Alarma este tratată de
 * taskul sporadic.
 */
public class PeriodicTelemetryTask implements Runnable {

    private final String deviceId;
    private final TemperatureSensor sensor;
    private final MqttConnection mqtt;
    private final BlockingQueue<Double> alarmEvents;

    // volatile: sunt citite aici, dar modificate de taskul aperiodic (alt thread)
    private volatile long periodMs = 2000;
    private volatile double threshold = 28.0;

    public PeriodicTelemetryTask(String deviceId, TemperatureSensor sensor, MqttConnection mqtt,
                                 BlockingQueue<Double> alarmEvents) {
        this.deviceId = deviceId;
        this.sensor = sensor;
        this.mqtt = mqtt;
        this.alarmEvents = alarmEvents;
    }

    @Override
    public void run() {
        long nextRelease = System.nanoTime();

        try {
            while (!Thread.currentThread().isInterrupted()) {
                long currentPeriod = periodMs;
                double temperature = sensor.read();
                long timestamp = System.currentTimeMillis();
                String telemetry = String.format(Locale.US, "%s;%d;%.2f",
                        deviceId, timestamp, temperature);
                mqtt.publish(Config.telemetryTopic(deviceId), telemetry);

                double currentThreshold = threshold;
                if (temperature > currentThreshold) {
                    alarmEvents.offer(temperature);
                }

                long periodNanos = Math.max(1, currentPeriod) * 1_000_000L;
                nextRelease += periodNanos;

                long delay = nextRelease - System.nanoTime();
                if (delay > 0) {
                    Thread.sleep(delay / 1_000_000L, (int) (delay % 1_000_000L));
                } else {
                    // Sistemul a întârziat: sarim eliberările ratate, dar păstrăm
                    // grila absolută, fără derivă.
                    long now = System.nanoTime();
                    if (nextRelease < now) {
                        long missed = (now - nextRelease) / periodNanos + 1;
                        nextRelease += missed * periodNanos;
                    }
                }
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }

    public void setPeriodMs(long periodMs) {
        this.periodMs = periodMs;
    }

    public void setThreshold(double threshold) {
        this.threshold = threshold;
    }

    public long getPeriodMs() {
        return periodMs;
    }

    public double getThreshold() {
        return threshold;
    }
}
