use rustidocs::app::client::client_data::Client;
use rustidocs::app::microservice::control::control_service::ControlService;
use rustidocs::app::operation::generic::{Applicable, Instruction, InstructionId, Transformable};
use rustidocs::app::operation::text::TextOperation;

#[test]
fn test_1client_writes_hello() {
    let mut service = ControlService::<String, TextOperation>::new(String::new());
    let mut client1 = Client::<String, TextOperation>::new(String::new(), 1);
    let mut client2 = Client::<String, TextOperation>::new(String::new(), 2);

    let instruction_0 = client1.apply_local_operation(TextOperation::Insert {
        position: 0,
        character: 'H',
    });
    let instruction_1 = client1.apply_local_operation(TextOperation::Insert {
        position: 1,
        character: 'E',
    });
    let instruction_2 = client1.apply_local_operation(TextOperation::Insert {
        position: 2,
        character: 'L',
    });
    let instruction_3 = client1.apply_local_operation(TextOperation::Insert {
        position: 3,
        character: 'L',
    });
    let instruction_4 = client1.apply_local_operation(TextOperation::Insert {
        position: 4,
        character: 'O',
    });
    let instruction_5 = client1.apply_local_operation(TextOperation::Insert {
        position: 5,
        character: 'W',
    });

    let instruction_0 = service.apply_operation(instruction_0).unwrap();
    let instruction_1 = service.apply_operation(instruction_1).unwrap();
    let instruction_2 = service.apply_operation(instruction_2).unwrap();
    let instruction_3 = service.apply_operation(instruction_3).unwrap();
    let instruction_4 = service.apply_operation(instruction_4).unwrap();
    let instruction_5 = service.apply_operation(instruction_5).unwrap();

    client1.receive_remote_instruction(instruction_0.clone());
    client1.receive_remote_instruction(instruction_1.clone());
    client1.receive_remote_instruction(instruction_2.clone());
    client1.receive_remote_instruction(instruction_3.clone());
    client1.receive_remote_instruction(instruction_4.clone());
    client1.receive_remote_instruction(instruction_5.clone());

    client2.receive_remote_instruction(instruction_0.clone());
    client2.receive_remote_instruction(instruction_1.clone());
    client2.receive_remote_instruction(instruction_2.clone());
    client2.receive_remote_instruction(instruction_3.clone());
    client2.receive_remote_instruction(instruction_4.clone());
    client2.receive_remote_instruction(instruction_5.clone());

    assert_eq!(client1.local_data, client2.local_data);
}
