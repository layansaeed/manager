package sa.nrd.job.services;

import org.springframework.stereotype.Service;
import sa.nrd.job.repository.BeneficiaryRepository;

@Service
public class BeneficiaryService {
    private final BeneficiaryRepository beneficiaryRepository;
    public BeneficiaryService(BeneficiaryRepository beneficiaryRepository) {
        this.beneficiaryRepository = beneficiaryRepository;
    }
    public Integer getCount() {
        return beneficiaryRepository.findAll().size();
    }
}
