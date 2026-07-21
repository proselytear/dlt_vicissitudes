package tech.prozy.dlt.operations;

import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.GetMapping;

@Controller
public class DltBackofficeController {
    @GetMapping("/dlt")
    public String backoffice() {
        return "dlt";
    }
}
