package ssatr.device;

import java.util.Locale;
import java.util.concurrent.BlockingQueue;

/**
 * TASK APERIODIC: execută comenzile primite de la business service.
 *
 * Comenzile sosesc oricând, pe MQTT, fără un interval minim între ele, și sunt
 * puse în coada commands. Fiecare comandă eliberează un job al taskului.
 * Comenzi care trebuie suportate:
 *
 *   SET_INTERVAL <ms>       schimbă perioada T a taskului periodic
 *   SET_THRESHOLD <valoare> schimbă pragul de alarmă
 *   RESET                   readuce senzorul la valoarea inițială
 *   STATUS                  raportează perioada și pragul curente
 *
 * După executarea fiecărei comenzi, device-ul publică pe Config.statusTopic(deviceId)
 * o confirmare: "deviceId;timestamp;text", de exemplu
 * "device-1;1727600000000;OK SET_INTERVAL 1000".
 */
public class AperiodicCommandTask implements Runnable {

    private final String deviceId;
    private final TemperatureSensor sensor;
    private final MqttConnection mqtt;
    private final BlockingQueue<String> commands;
    private final PeriodicTelemetryTask periodic;

    public AperiodicCommandTask(String deviceId, TemperatureSensor sensor, MqttConnection mqtt,
                                BlockingQueue<String> commands, PeriodicTelemetryTask periodic) {
        this.deviceId = deviceId;
        this.sensor = sensor;
        this.mqtt = mqtt;
        this.commands = commands;
        this.periodic = periodic;
    }

    @Override
    public void run() {
        try {
            while (true) {
                String command = commands.take().trim();
                String response;
                String[] parts = command.split("\\s+", 2);
                String name = parts[0].toUpperCase(Locale.US);
                String parameter = parts.length == 2 ? parts[1].trim() : "";

                switch (name) {
                    case "SET_INTERVAL":
                        try {
                            long period = Long.parseLong(parameter);
                            if (period <= 0) {
                                throw new NumberFormatException("perioda trebuie sa fie pozitiva");
                            }
                            periodic.setPeriodMs(period);
                            response = "OK SET_INTERVAL " + period;
                        } catch (NumberFormatException ex) {
                            response = "ERROR invalid parameter for SET_INTERVAL: " + parameter;
                        }
                        break;
                    case "SET_THRESHOLD":
                        try {
                            double threshold = Double.parseDouble(parameter);
                            if (!Double.isFinite(threshold) || threshold <= 0) {
                                throw new NumberFormatException("pragul trebuie sa fie pozitiv");
                            }
                            periodic.setThreshold(threshold);
                            response = String.format(Locale.US, "OK SET_THRESHOLD %.2f", threshold);
                        } catch (NumberFormatException ex) {
                            response = "ERROR invalid parameter for SET_THRESHOLD: " + parameter;
                        }
                        break;
                    case "RESET":
                        if (!parameter.isEmpty()) {
                            response = "ERROR RESET does not accept parameters";
                        } else {
                            sensor.reset();
                            response = "OK RESET";
                        }
                        break;
                    case "STATUS":
                        if (!parameter.isEmpty()) {
                            response = "ERROR STATUS does not accept parameters";
                        } else {
                            response = String.format(Locale.US, "OK STATUS %d %.2f",
                                    periodic.getPeriodMs(), periodic.getThreshold());
                        }
                        break;
                    default:
                        response = "ERROR unknown command: " + name;
                        break;
                }

                String status = String.format(Locale.US, "%s;%d;%s",
                        deviceId, System.currentTimeMillis(), response);
                mqtt.publish(Config.statusTopic(deviceId), status);
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }
}
